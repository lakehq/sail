// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

use std::io::Cursor;
use std::sync::Arc;

use sail_catalog::error::{CatalogError, CatalogObject};
use sail_common_hms::hms::{
    AlterTableRequest, CreateTableRequest, Database, DropDatabaseRequest, GetCatalogsResponse,
    GetDatabaseRequest, GetTableRequest, GetTableResult, GetTablesRequest, GetTablesResult,
    PrincipalType, Table, ThriftHiveMetastoreClient,
};
use sail_thrift::transport::{read_message, write_message};
use sail_thrift::{Client, Connector, ReadHalf, Transport, WriteHalf};
use thrift::protocol::{
    TBinaryInputProtocol, TBinaryOutputProtocol, TFieldIdentifier, TInputProtocol,
    TMessageIdentifier, TMessageType, TOutputProtocol, TSerializable, TStructIdentifier, TType,
};
use thrift::{ApplicationError, ApplicationErrorKind};
use tokio::io::{BufReader, DuplexStream};
use tokio::sync::{Mutex, mpsc};

use super::{
    HmsProtocolVersion, HmsVersionConfig, alter_table, create_database, create_table,
    detect_version, drop_database, get_database, get_table, get_tables_by_name,
    resolve_default_catalog,
};

struct TestConnector {
    peers: mpsc::UnboundedSender<DuplexStream>,
}

#[async_trait::async_trait]
impl Connector for TestConnector {
    async fn connect(&self) -> std::io::Result<(ReadHalf, WriteHalf)> {
        let (client, peer) = tokio::io::duplex(16 * 1024);
        self.peers
            .send(peer)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let (reader, writer) = tokio::io::split(client);
        Ok((Box::new(reader), Box::new(writer)))
    }
}

fn mock_client() -> (
    ThriftHiveMetastoreClient,
    mpsc::UnboundedReceiver<DuplexStream>,
) {
    let (peers, receiver) = mpsc::unbounded_channel();
    (
        ThriftHiveMetastoreClient(Client::new(TestConnector { peers }, Transport::Buffered)),
        receiver,
    )
}

fn encode_ok_reply(
    method: &str,
    sequence: i32,
    write_success: impl FnOnce(&mut dyn TOutputProtocol) -> thrift::Result<()>,
) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut p = TBinaryOutputProtocol::new(&mut bytes, true);
    p.write_message_begin(&TMessageIdentifier::new(
        method,
        TMessageType::Reply,
        sequence,
    ))
    .unwrap();
    p.write_struct_begin(&TStructIdentifier::new("result"))
        .unwrap();
    write_success(&mut p).unwrap();
    p.write_field_stop().unwrap();
    p.write_struct_end().unwrap();
    p.write_message_end().unwrap();
    bytes
}

fn encode_unknown_method(method: &str, sequence: i32) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut p = TBinaryOutputProtocol::new(&mut bytes, true);
    p.write_message_begin(&TMessageIdentifier::new(
        method,
        TMessageType::Exception,
        sequence,
    ))
    .unwrap();
    let error = ApplicationError::new(
        ApplicationErrorKind::UnknownMethod,
        format!("Invalid method name: '{method}'"),
    );
    thrift::Error::write_application_error_to_out_protocol(&error, &mut p).unwrap();
    p.write_message_end().unwrap();
    bytes
}

fn read_single_struct_arg<T: TSerializable>(
    protocol: &mut dyn TInputProtocol,
    target_field_id: i16,
) -> T {
    protocol.read_struct_begin().unwrap();
    let mut found = None;
    loop {
        let field = protocol.read_field_begin().unwrap();
        if field.field_type == TType::Stop {
            break;
        }
        if field.id == Some(target_field_id) && field.field_type == TType::Struct {
            found = Some(T::read_from_in_protocol(protocol).unwrap());
        } else {
            protocol.skip(field.field_type).unwrap();
        }
        protocol.read_field_end().unwrap();
    }
    protocol.read_struct_end().unwrap();
    found.unwrap()
}

#[derive(Debug, Default)]
struct RecordedPayloads {
    methods: Vec<String>,
    v4_catalogs: Vec<(String, Option<String>)>,
    table_writes: Vec<(String, Table)>,
}

fn spawn_mock_server(
    mut peers: mpsc::UnboundedReceiver<DuplexStream>,
    supported_version: HmsProtocolVersion,
    recorded: Arc<Mutex<RecordedPayloads>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(peer) = peers.recv().await {
            let recorded = recorded.clone();
            tokio::spawn(async move {
                let (reader, mut writer) = tokio::io::split(peer);
                let mut reader = BufReader::new(reader);
                while let Ok(request) = read_message(&mut reader, Transport::Buffered).await {
                    let mut protocol = TBinaryInputProtocol::new(Cursor::new(&request), true);
                    let header = protocol.read_message_begin().unwrap();

                    {
                        let mut rec = recorded.lock().await;
                        rec.methods.push(header.name.clone());
                        match header.name.as_str() {
                            "create_database" => {
                                let db: Database = read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs.push((header.name.clone(), db.catalog_name));
                                }
                            }
                            "get_database_req" => {
                                let req: GetDatabaseRequest =
                                    read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs
                                        .push((header.name.clone(), req.catalog_name));
                                }
                            }
                            "drop_database_req" => {
                                let req: DropDatabaseRequest =
                                    read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs
                                        .push((header.name.clone(), req.catalog_name));
                                }
                            }
                            "get_table_req" => {
                                let req: GetTableRequest = read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs.push((header.name.clone(), req.cat_name));
                                }
                            }
                            "get_table_objects_by_name_req" => {
                                let req: GetTablesRequest =
                                    read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs.push((header.name.clone(), req.cat_name));
                                }
                            }
                            "create_table" => {
                                let tbl: Table = read_single_struct_arg(&mut protocol, 1);
                                rec.table_writes.push((header.name.clone(), tbl));
                            }
                            "alter_table" => {
                                let tbl: Table = read_single_struct_arg(&mut protocol, 3);
                                rec.table_writes.push((header.name.clone(), tbl));
                            }
                            "create_table_req" => {
                                let req: CreateTableRequest =
                                    read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs
                                        .push((header.name.clone(), req.table.cat_name.clone()));
                                }
                                rec.table_writes.push((header.name.clone(), req.table));
                            }
                            "alter_table_req" => {
                                let req: AlterTableRequest =
                                    read_single_struct_arg(&mut protocol, 1);
                                if supported_version == HmsProtocolVersion::V4 {
                                    rec.v4_catalogs
                                        .push(("alter_table_req.cat".to_string(), req.cat_name));
                                    rec.v4_catalogs.push((
                                        "alter_table_req.table.cat".to_string(),
                                        req.table.cat_name.clone(),
                                    ));
                                }
                                rec.table_writes.push((header.name.clone(), req.table));
                            }
                            _ => {
                                protocol.skip(TType::Struct).unwrap();
                            }
                        }
                    }
                    protocol.read_message_end().unwrap();

                    let reply = match (supported_version, header.name.as_str()) {
                        (HmsProtocolVersion::V4, "get_database_req") | (_, "get_database") => {
                            let db = Database {
                                name: Some("default".to_string()),
                                catalog_name: (supported_version == HmsProtocolVersion::V4)
                                    .then(|| "custom_cat".to_string()),
                                ..Default::default()
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                db.write_to_out_protocol(p)?;
                                p.write_field_end()
                            })
                        }
                        (_, "create_database") => {
                            encode_ok_reply(&header.name, header.sequence_number, |_| Ok(()))
                        }
                        (HmsProtocolVersion::V3 | HmsProtocolVersion::V4, "get_catalogs") => {
                            let resp = GetCatalogsResponse {
                                names: Some(vec!["hive".to_string()]),
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                resp.write_to_out_protocol(p)?;
                                p.write_field_end()
                            })
                        }
                        (HmsProtocolVersion::V4, "drop_database_req")
                        | (HmsProtocolVersion::V2 | HmsProtocolVersion::V3, "drop_database") => {
                            encode_ok_reply(&header.name, header.sequence_number, |_| Ok(()))
                        }
                        (HmsProtocolVersion::V2, "get_table") => {
                            let tbl = Table {
                                db_name: Some("default".to_string()),
                                table_name: Some("orders".to_string()),
                                ..Default::default()
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                tbl.write_to_out_protocol(p)?;
                                p.write_field_end()
                            })
                        }
                        (HmsProtocolVersion::V3 | HmsProtocolVersion::V4, "get_table_req") => {
                            let result = GetTableResult {
                                table: Table {
                                    db_name: Some("default".to_string()),
                                    table_name: Some("orders".to_string()),
                                    id: (supported_version == HmsProtocolVersion::V4).then_some(42),
                                    ..Default::default()
                                },
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                result.write_to_out_protocol(p)?;
                                p.write_field_end()
                            })
                        }
                        (HmsProtocolVersion::V2, "get_table_objects_by_name") => {
                            let tbl = Table {
                                db_name: Some("default".to_string()),
                                table_name: Some("orders".to_string()),
                                ..Default::default()
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::List,
                                    0,
                                ))?;
                                p.write_list_begin(&thrift::protocol::TListIdentifier::new(
                                    TType::Struct,
                                    1,
                                ))?;
                                tbl.write_to_out_protocol(p)?;
                                p.write_list_end()?;
                                p.write_field_end()
                            })
                        }
                        (
                            HmsProtocolVersion::V3 | HmsProtocolVersion::V4,
                            "get_table_objects_by_name_req",
                        ) => {
                            let result = GetTablesResult {
                                tables: vec![Table {
                                    db_name: Some("default".to_string()),
                                    table_name: Some("orders".to_string()),
                                    ..Default::default()
                                }],
                            };
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                result.write_to_out_protocol(p)?;
                                p.write_field_end()
                            })
                        }
                        (HmsProtocolVersion::V4, "create_table_req")
                        | (HmsProtocolVersion::V2 | HmsProtocolVersion::V3, "create_table") => {
                            encode_ok_reply(&header.name, header.sequence_number, |_| Ok(()))
                        }
                        (HmsProtocolVersion::V4, "alter_table_req") => {
                            encode_ok_reply(&header.name, header.sequence_number, |p| {
                                p.write_field_begin(&TFieldIdentifier::new(
                                    "success",
                                    TType::Struct,
                                    0,
                                ))?;
                                p.write_struct_begin(&TStructIdentifier::new(
                                    "AlterTableResponse",
                                ))?;
                                p.write_field_stop()?;
                                p.write_struct_end()?;
                                p.write_field_end()
                            })
                        }
                        (HmsProtocolVersion::V2 | HmsProtocolVersion::V3, "alter_table") => {
                            encode_ok_reply(&header.name, header.sequence_number, |_| Ok(()))
                        }
                        _ => encode_unknown_method(&header.name, header.sequence_number),
                    };

                    if write_message(&mut writer, Transport::Buffered, &reply)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    })
}

#[test]
fn test_parse_hms_version_config() {
    assert_eq!(
        HmsVersionConfig::from_config(None).unwrap(),
        HmsVersionConfig::Auto
    );
    assert_eq!(
        HmsVersionConfig::from_config(Some("")).unwrap(),
        HmsVersionConfig::Auto
    );
    assert_eq!(
        HmsVersionConfig::from_config(Some("auto")).unwrap(),
        HmsVersionConfig::Auto
    );
    assert_eq!(
        HmsVersionConfig::from_config(Some("AUTO")).unwrap(),
        HmsVersionConfig::Auto
    );

    for raw in [
        "2", "2.x", "2.3", "2.3.10", "v2", "hms2", "hive2", "hive-2.3",
    ] {
        assert_eq!(
            HmsVersionConfig::from_config(Some(raw)).unwrap(),
            HmsVersionConfig::Pinned(HmsProtocolVersion::V2),
            "expected V2 for '{raw}'"
        );
    }
    for raw in [
        "3", "3.x", "3.1", "3.1.3", "v3", "hms3", "hive3", "hive-3.1",
    ] {
        assert_eq!(
            HmsVersionConfig::from_config(Some(raw)).unwrap(),
            HmsVersionConfig::Pinned(HmsProtocolVersion::V3),
            "expected V3 for '{raw}'"
        );
    }
    for raw in [
        "4", "4.x", "4.0", "4.0.0", "4.0.1", "4.1.0", "4.2.1", "v4", "hms4", "hive4",
    ] {
        assert_eq!(
            HmsVersionConfig::from_config(Some(raw)).unwrap(),
            HmsVersionConfig::Pinned(HmsProtocolVersion::V4),
            "expected V4 for '{raw}'"
        );
    }

    for invalid in ["1", "5", "invalid", "3.1.beta", "2."] {
        let error = HmsVersionConfig::from_config(Some(invalid)).unwrap_err();
        assert!(
            matches!(error, CatalogError::InvalidArgument(_)),
            "expected InvalidArgument for '{invalid}', got {error:?}"
        );
    }
}

#[tokio::test]
async fn test_detect_version_routes_v2_v3_v4() {
    for expected in [
        HmsProtocolVersion::V2,
        HmsProtocolVersion::V3,
        HmsProtocolVersion::V4,
    ] {
        let (client, peers) = mock_client();
        let recorded = Arc::new(Mutex::new(RecordedPayloads::default()));
        let server = spawn_mock_server(peers, expected, recorded.clone());

        let detected = detect_version(&client).await.unwrap();
        assert_eq!(detected, expected);

        let methods = recorded.lock().await.methods.clone();
        match expected {
            HmsProtocolVersion::V4 => assert_eq!(methods, vec!["get_database_req"]),
            HmsProtocolVersion::V3 => assert_eq!(methods, vec!["get_database_req", "get_catalogs"]),
            HmsProtocolVersion::V2 => assert_eq!(methods, vec!["get_database_req", "get_catalogs"]),
        }
        server.abort();
    }
}

#[tokio::test]
async fn test_version_routing_selects_expected_rpcs_and_payloads() {
    for (version, expected_methods) in [
        (
            HmsProtocolVersion::V2,
            vec![
                "get_database",
                "get_table",
                "get_table_objects_by_name",
                "create_table",
                "alter_table",
                "drop_database",
            ],
        ),
        (
            HmsProtocolVersion::V3,
            vec![
                "get_database",
                "get_table_req",
                "get_table_objects_by_name_req",
                "create_table",
                "alter_table",
                "drop_database",
            ],
        ),
        (
            HmsProtocolVersion::V4,
            vec![
                "get_database_req",
                "get_table_req",
                "get_table_objects_by_name_req",
                "create_table_req",
                "alter_table_req",
                "drop_database_req",
            ],
        ),
    ] {
        let (client, peers) = mock_client();
        let recorded = Arc::new(Mutex::new(RecordedPayloads::default()));
        let server = spawn_mock_server(peers, version, recorded.clone());

        let default_catalog = resolve_default_catalog(version, &client).await.unwrap();
        if version == HmsProtocolVersion::V4 {
            assert_eq!(default_catalog.as_deref(), Some("custom_cat"));
            // Clear the probe method recorded during resolve_default_catalog before checking routed RPCs.
            recorded.lock().await.methods.clear();
        } else {
            assert!(default_catalog.is_none());
        }

        create_database(
            &client,
            Database {
                name: Some("default".to_string()),
                ..Default::default()
            },
            "default",
            default_catalog.as_deref(),
            false,
            0,
        )
        .await
        .unwrap();

        let db = get_database(version, &client, "default", default_catalog.as_deref())
            .await
            .unwrap();
        assert_eq!(db.name.as_deref(), Some("default"));

        let fetched = get_table(
            version,
            &client,
            "default",
            "orders",
            default_catalog.as_deref(),
            "fetch",
        )
        .await
        .unwrap();
        assert_eq!(fetched.table_name.as_deref(), Some("orders"));

        let empty = get_tables_by_name(
            version,
            &client,
            "default",
            vec![],
            default_catalog.as_deref(),
        )
        .await
        .unwrap();
        assert!(empty.is_empty());

        let tables = get_tables_by_name(
            version,
            &client,
            "default",
            vec!["orders".to_string()],
            default_catalog.as_deref(),
        )
        .await
        .unwrap();
        assert_eq!(tables.len(), 1);

        // Populate V3/V4 optional fields so we can verify V2/V3 sanitization on the wire.
        let populated_table = Table {
            db_name: Some("default".to_string()),
            table_name: Some("orders".to_string()),
            cat_name: (version != HmsProtocolVersion::V4).then(|| "hive".to_string()),
            owner_type: Some(PrincipalType::USER),
            id: Some(99),
            ..Default::default()
        };

        create_table(
            version,
            &client,
            "default",
            "orders",
            populated_table.clone(),
            default_catalog.as_deref(),
            CatalogObject::Table,
            false,
            0,
        )
        .await
        .unwrap();

        alter_table(
            version,
            &client,
            "default",
            "orders",
            populated_table,
            default_catalog.as_deref(),
        )
        .await
        .unwrap();

        drop_database(
            version,
            &client,
            "default",
            default_catalog.as_deref(),
            false,
            false,
            false,
            0,
        )
        .await
        .unwrap();

        let rec = recorded.lock().await;
        let mut expected = vec!["create_database"];
        expected.extend(expected_methods);
        assert_eq!(rec.methods, expected, "mismatch for HMS {version}");

        assert_eq!(rec.table_writes.len(), 2);
        match version {
            HmsProtocolVersion::V2 => {
                for (method, tbl) in &rec.table_writes {
                    assert!(
                        tbl.cat_name.is_none(),
                        "V2 {method} should strip cat_name, got {:?}",
                        tbl.cat_name
                    );
                    assert!(
                        tbl.owner_type.is_none(),
                        "V2 {method} should strip owner_type, got {:?}",
                        tbl.owner_type
                    );
                    assert!(
                        tbl.id.is_none(),
                        "V2 {method} should strip id, got {:?}",
                        tbl.id
                    );
                }
            }
            HmsProtocolVersion::V3 => {
                for (method, tbl) in &rec.table_writes {
                    assert!(
                        tbl.id.is_none(),
                        "V3 {method} should strip id, got {:?}",
                        tbl.id
                    );
                }
            }
            HmsProtocolVersion::V4 => {
                assert_eq!(
                    rec.v4_catalogs,
                    vec![
                        (
                            "create_database".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        (
                            "get_database_req".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        ("get_table_req".to_string(), Some("custom_cat".to_string())),
                        (
                            "get_table_objects_by_name_req".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        (
                            "create_table_req".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        (
                            "alter_table_req.cat".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        (
                            "alter_table_req.table.cat".to_string(),
                            Some("custom_cat".to_string())
                        ),
                        (
                            "drop_database_req".to_string(),
                            Some("custom_cat".to_string())
                        ),
                    ]
                );
            }
        }
        server.abort();
    }
}
