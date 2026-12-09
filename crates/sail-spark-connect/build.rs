// SPDX-License-Identifier: Apache-2.0

//! Build script that generates Rust from the .proto files.
//! and also converts json to Rust constants.

use std::collections::BTreeMap;
use std::path::PathBuf;

use prost::Message;
use prost_build::Config;
use quote::{format_ident, quote};
use serde::Deserialize;

fn clear_map_entry_at_path(
    messages: &mut [prost_types::DescriptorProto],
    path: &[&str],
    loc_prefix: &[i32],
    list_tag: i32,
    missing_locations: &mut Vec<Vec<i32>>,
) -> Result<(), String> {
    let Some((&head, tail)) = path.split_first() else {
        return Err("empty descriptor path".to_string());
    };
    let (idx, msg) = messages
        .iter_mut()
        .enumerate()
        .find(|(_, m)| m.name() == head)
        .ok_or_else(|| format!("descriptor message `{head}` not found"))?;
    let idx = i32::try_from(idx).map_err(|e| e.to_string())?;
    let mut loc_path = Vec::with_capacity(loc_prefix.len() + 2);
    loc_path.extend_from_slice(loc_prefix);
    loc_path.push(list_tag);
    loc_path.push(idx);
    if tail.is_empty() {
        if let Some(opts) = msg.options.as_mut() {
            opts.map_entry = None;
        }
        missing_locations.push(loc_path.clone());
        for field_idx in 0..msg.field.len() {
            let field_idx = i32::try_from(field_idx).map_err(|e| e.to_string())?;
            let mut field_loc = Vec::with_capacity(loc_path.len() + 2);
            field_loc.extend_from_slice(&loc_path);
            field_loc.push(2);
            field_loc.push(field_idx);
            missing_locations.push(field_loc);
        }
        Ok(())
    } else {
        clear_map_entry_at_path(&mut msg.nested_type, tail, &loc_path, 3, missing_locations)
    }
}

fn clear_wire_ordered_map_entries(
    fds: &mut prost_types::FileDescriptorSet,
) -> Result<Vec<String>, String> {
    const TARGETS: &[(&str, &[&[&str]])] = &[
        (
            "spark/connect/commands.proto",
            &[
                &["WriteOperation", "OptionsEntry"],
                &["WriteOperationV2", "OptionsEntry"],
                &["WriteOperationV2", "TablePropertiesEntry"],
                &["WriteStreamOperationStart", "OptionsEntry"],
            ],
        ),
        (
            "spark/connect/relations.proto",
            &[
                &["Read", "NamedTable", "OptionsEntry"],
                &["Read", "DataSource", "OptionsEntry"],
            ],
        ),
        (
            "spark/connect/catalog.proto",
            &[
                &["CreateExternalTable", "OptionsEntry"],
                &["CreateTable", "OptionsEntry"],
            ],
        ),
    ];

    let mut synthetic_entries = Vec::new();
    for &(file_name, paths) in TARGETS {
        let file = fds
            .file
            .iter_mut()
            .find(|f| f.name() == file_name)
            .ok_or_else(|| format!("FileDescriptorProto `{file_name}` not found"))?;
        let package = file.package().to_string();
        let mut missing_locations = Vec::new();
        for &path in paths {
            clear_map_entry_at_path(&mut file.message_type, path, &[], 4, &mut missing_locations)?;
            let joined = path.join(".");
            if package.is_empty() {
                synthetic_entries.push(format!(".{joined}"));
            } else {
                synthetic_entries.push(format!(".{package}.{joined}"));
            }
        }
        if let Some(sci) = file.source_code_info.as_mut() {
            for loc_path in missing_locations {
                if !sci.location.iter().any(|l| l.path == loc_path) {
                    sci.location.push(prost_types::source_code_info::Location {
                        path: loc_path,
                        ..Default::default()
                    });
                }
            }
            sci.location.sort_by(|a, b| a.path.cmp(&b.path));
        }
    }
    Ok(synthetic_entries)
}

fn build_proto() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);
    let descriptor_path = out_dir.join("spark_connect_descriptor.bin");
    let discard_dir = out_dir.join("reflection_discard");
    std::fs::create_dir_all(&discard_dir)?;

    let mut pass1_config = Config::new();
    pass1_config.skip_debug([
        "spark.connect.LocalRelation",
        "spark.connect.ExecutePlanResponse.ArrowBatch",
    ]);
    tonic_prost_build::configure()
        .protoc_arg("--experimental_allow_proto3_optional")
        .out_dir(&discard_dir)
        .file_descriptor_set_path(&descriptor_path)
        .compile_well_known_types(true)
        .extern_path(".google.protobuf", "::pbjson_types")
        .build_server(true)
        .compile_with_config(
            pass1_config,
            &[
                "proto/spark/connect/base.proto",
                "proto/spark/connect/catalog.proto",
                "proto/spark/connect/commands.proto",
                "proto/spark/connect/common.proto",
                "proto/spark/connect/example_plugins.proto",
                "proto/spark/connect/expressions.proto",
                "proto/spark/connect/ml.proto",
                "proto/spark/connect/ml_common.proto",
                "proto/spark/connect/relations.proto",
                "proto/spark/connect/types.proto",
            ],
            &["proto"],
        )?;

    let raw_bytes = std::fs::read(&descriptor_path)?;
    let mut fds = prost_types::FileDescriptorSet::decode(raw_bytes.as_slice())?;
    let synthetic_entries = clear_wire_ordered_map_entries(&mut fds)?;

    let mut pass2_config = Config::new();
    pass2_config.skip_debug([
        "spark.connect.LocalRelation",
        "spark.connect.ExecutePlanResponse.ArrowBatch",
    ]);
    pass2_config.disable_comments(synthetic_entries);
    let modified_bytes = prost::Message::encode_to_vec(&fds);
    tonic_prost_build::configure()
        .compile_well_known_types(true)
        .extern_path(".google.protobuf", "::pbjson_types")
        .build_server(true)
        .compile_fds_with_config(fds, pass2_config)?;

    pbjson_build::Builder::new()
        .register_descriptors(&modified_bytes)?
        .build(&[".spark.connect"])?;
    patch_wire_map_serde(&out_dir.join("spark.connect.serde.rs"))?;
    Ok(())
}

fn replace_in_impl_block(
    src: &mut String,
    header: &str,
    target: &str,
    replacement: &str,
) -> Result<(), String> {
    let start = src
        .find(header)
        .ok_or_else(|| format!("missing `{header}` in spark.connect.serde.rs"))?;
    let tail = src
        .get(start..)
        .ok_or_else(|| format!("invalid slice start for `{header}`"))?;
    let rel_end = tail
        .find("\n}\n")
        .ok_or_else(|| format!("unterminated impl block `{header}` in spark.connect.serde.rs"))?;
    let end = start + rel_end + 3;
    let block = src
        .get(start..end)
        .ok_or_else(|| format!("invalid slice range for `{header}`"))?;
    let pos = block
        .find(target)
        .ok_or_else(|| format!("missing `{target}` inside `{header}`"))?;
    if block
        .get(pos + target.len()..)
        .is_some_and(|rest| rest.contains(target))
    {
        return Err(format!("ambiguous `{target}` inside `{header}`"));
    }
    src.replace_range(start + pos..start + pos + target.len(), replacement);
    Ok(())
}

fn patch_wire_map_serde(serde_path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    const WIRE_MAP_FIELDS: &[(&str, &str, &str)] = &[
        ("WriteOperation", "options", "options"),
        ("WriteOperationV2", "options", "options"),
        ("WriteOperationV2", "table_properties", "tableProperties"),
        ("WriteStreamOperationStart", "options", "options"),
        ("read::NamedTable", "options", "options"),
        ("read::DataSource", "options", "options"),
        ("CreateExternalTable", "options", "options"),
        ("CreateTable", "options", "options"),
    ];

    let mut serde_src = std::fs::read_to_string(serde_path)?;
    for &(rust_type, rust_field, json_field) in WIRE_MAP_FIELDS {
        let ser_header = format!("impl serde::Serialize for {rust_type} {{");
        let ser_target =
            format!("struct_ser.serialize_field(\"{json_field}\", &self.{rust_field})?;");
        let ser_replacement = format!(
            "struct_ser.serialize_field(\"{json_field}\", &wire_map_serde::AsProtoMap(&self.{rust_field}))?;"
        );
        replace_in_impl_block(&mut serde_src, &ser_header, &ser_target, &ser_replacement)?;

        let de_header = format!("impl<'de> serde::Deserialize<'de> for {rust_type} {{");
        let de_target = format!("{rust_field}__ = Some(map_.next_value()?);");
        let de_replacement = format!(
            "{rust_field}__ = Some(map_.next_value_seed(wire_map_serde::WireMapSeed(std::marker::PhantomData))?);"
        );
        replace_in_impl_block(&mut serde_src, &de_header, &de_target, &de_replacement)?;
    }

    serde_src.push_str(
        r#"
mod wire_map_serde {
    pub(super) trait WireMapEntry: Sized {
        fn entry_kv(&self) -> (&str, &str);
        fn from_entry_kv(key: String, value: String) -> Self;
    }

    macro_rules! impl_wire_map_entry {
        ($ty:path) => {
            impl WireMapEntry for $ty {
                fn entry_kv(&self) -> (&str, &str) {
                    (self.key.as_str(), self.value.as_str())
                }

                fn from_entry_kv(key: String, value: String) -> Self {
                    Self { key, value }
                }
            }
        };
    }

    impl_wire_map_entry!(super::write_operation::OptionsEntry);
    impl_wire_map_entry!(super::write_operation_v2::OptionsEntry);
    impl_wire_map_entry!(super::write_operation_v2::TablePropertiesEntry);
    impl_wire_map_entry!(super::write_stream_operation_start::OptionsEntry);
    impl_wire_map_entry!(super::read::named_table::OptionsEntry);
    impl_wire_map_entry!(super::read::data_source::OptionsEntry);
    impl_wire_map_entry!(super::create_external_table::OptionsEntry);
    impl_wire_map_entry!(super::create_table::OptionsEntry);

    pub(super) struct AsProtoMap<'a, E>(pub(super) &'a [E]);

    impl<E: WireMapEntry> serde::Serialize for AsProtoMap<'_, E> {
        fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            use serde::ser::SerializeMap;
            let mut map = serializer.serialize_map(Some(self.0.len()))?;
            for entry in self.0 {
                let (k, v) = entry.entry_kv();
                map.serialize_entry(k, v)?;
            }
            map.end()
        }
    }

    pub(super) struct WireMapSeed<E>(pub(super) std::marker::PhantomData<E>);

    impl<'de, E> serde::de::DeserializeSeed<'de> for WireMapSeed<E>
    where
        E: WireMapEntry + serde::Deserialize<'de>,
    {
        type Value = Vec<E>;

        fn deserialize<D>(self, deserializer: D) -> std::result::Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct WireMapVisitor<E>(std::marker::PhantomData<E>);

            impl<'de, E> serde::de::Visitor<'de> for WireMapVisitor<E>
            where
                E: WireMapEntry + serde::Deserialize<'de>,
            {
                type Value = Vec<E>;

                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a map object or sequence of key/value entries")
                }

                fn visit_map<M>(self, mut access: M) -> std::result::Result<Self::Value, M::Error>
                where
                    M: serde::de::MapAccess<'de>,
                {
                    let mut out = Vec::with_capacity(access.size_hint().unwrap_or(0));
                    while let Some((k, v)) = access.next_entry::<String, String>()? {
                        out.push(E::from_entry_kv(k, v));
                    }
                    Ok(out)
                }

                fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                    while let Some(entry) = seq.next_element::<E>()? {
                        out.push(entry);
                    }
                    Ok(out)
                }
            }

            deserializer.deserialize_any(WireMapVisitor(std::marker::PhantomData))
        }
    }
}
"#,
    );
    std::fs::write(serde_path, serde_src)?;
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SparkConfig {
    #[expect(dead_code)]
    spark_version: String,
    #[expect(dead_code)]
    comment: String,
    entries: Vec<SparkConfigEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SparkConfigEntry {
    key: String,
    doc: String,
    default_value: Option<String>,
    #[serde(default)]
    alternatives: Vec<String>,
    fallback: Option<String>,
    #[serde(default)]
    is_static: bool,
    deprecated: Option<SparkConfigNotice>,
    removed: Option<SparkConfigNotice>,
    // Spark supports "prepending" the value of another configuration key.
    // This is only used in a few places such as the Java options configuration.
    // We do not support this feature in the Rust implementation.
    // Reference: `org.apache.spark.internal.config.ConfigBuilder#withPrepended`
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SparkConfigNotice {
    version: String,
    comment: String,
}

fn apply_spark_config_overrides(config: &mut SparkConfig) {
    // TODO: remove these overrides
    config.entries.iter_mut().for_each(|entry| {
        // Spark 4.1+ changes the local relation cache threshold from 64 MB to 1 MB
        // which causes DataFrame creation more likely to fail since we do not support
        // caching local relations as artifacts yet.
        // Here we override the default value to 2^31-1 (2147483647, Integer.MAX_VALUE)
        // to effectively turn off local relation caching. We use 2^31-1 instead of 2^31
        // because the JVM Spark Connect client parses this value with Integer.parseInt,
        // which overflows for values greater than 2^31-1.
        if entry.key == "spark.sql.session.localRelationCacheThreshold" {
            entry.default_value = Some("2147483647".to_string())
        }
        // Spark 4.1+ enables safe conversion to Arrow by default, but we turn it off
        // to avoid a few PySpark test failures caused by datetime conversions.
        // More investigation is needed here.
        if entry.key == "spark.sql.execution.pandas.convertToArrowArraySafely" {
            entry.default_value = Some("false".to_string())
        }
        // Spark 4.1+ allows plan compression which we do not support yet, so we turn it off.
        if entry.key == "spark.connect.session.planCompression.threshold" {
            entry.default_value = Some("-1".to_string())
        }
    });
}

fn build_spark_config(versions: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let word_boundary = regex::Regex::new(r"(?P<first>[a-z])(?P<second>[A-Z])")?;
    let key_const_name = |key: &str| -> String {
        let key = word_boundary.replace_all(key, "${first}_${second}");
        key.replace('.', "_").to_uppercase()
    };

    let delta_config_path = "data/config/delta.json";
    println!("cargo:rerun-if-changed={delta_config_path}");
    let delta_config = serde_json::from_str::<Vec<SparkConfigEntry>>(&std::fs::read_to_string(
        delta_config_path,
    )?)?;

    let iceberg_config_path = "data/config/iceberg.json";
    println!("cargo:rerun-if-changed={iceberg_config_path}");
    let iceberg_config = serde_json::from_str::<Vec<SparkConfigEntry>>(&std::fs::read_to_string(
        iceberg_config_path,
    )?)?;

    let mut configs = Vec::with_capacity(versions.len());
    for &version in versions {
        let path = format!("data/config/spark-{version}.json");
        println!("cargo:rerun-if-changed={path}");
        let mut config = serde_json::from_str::<SparkConfig>(&std::fs::read_to_string(&path)?)?;
        apply_spark_config_overrides(&mut config);
        config.entries.extend(delta_config.iter().cloned());
        config.entries.extend(iceberg_config.iter().cloned());
        configs.push((version, config));
    }

    let mut entries_by_key: BTreeMap<String, Vec<(SparkConfigEntry, Vec<&str>)>> = BTreeMap::new();
    for (version, config) in &configs {
        for entry in &config.entries {
            let variants = entries_by_key.entry(entry.key.clone()).or_default();
            if let Some((_, versions)) = variants.iter_mut().find(|(x, _)| x == entry) {
                versions.push(*version);
            } else {
                variants.push((entry.clone(), vec![*version]));
            }
        }
    }

    let keys = entries_by_key
        .keys()
        .map(|key| {
            let const_name = format_ident!("{}", key_const_name(key));
            quote! {
                pub const #const_name: &str = #key;
            }
        })
        .collect::<Vec<_>>();

    let notice_to_token_stream = |notice: &Option<SparkConfigNotice>| match notice {
        None => quote! { None },
        Some(notice) => {
            let version = &notice.version;
            let comment = &notice.comment;
            quote! {
                Some(SparkConfigNotice {
                    version: #version,
                    comment: #comment,
                })
            }
        }
    };

    let entry_to_token_stream = |entry: &SparkConfigEntry| {
        let key_const_name = format_ident!("{}", key_const_name(&entry.key));
        let default_value = match &entry.default_value {
            None => quote! { None },
            Some(x) => quote! { Some(#x) },
        };
        let alternatives = &entry.alternatives;
        let fallback = match &entry.fallback {
            None => quote! { None },
            Some(x) => {
                quote! { Some(#x) }
            }
        };
        let is_static = entry.is_static;
        let deprecated = notice_to_token_stream(&entry.deprecated);
        let removed = notice_to_token_stream(&entry.removed);
        quote! {
            SparkConfigEntry {
                key: SparkConfigKey::#key_const_name,
                default_value: #default_value,
                alternatives: &[#(#alternatives),*],
                fallback: #fallback,
                is_static: #is_static,
                deprecated: #deprecated,
                removed: #removed,
            }
        }
    };

    let mut entries = Vec::new();
    for variants in entries_by_key.values_mut() {
        variants.sort_by_key(|(_, versions)| versions[0]);
        entries.extend(variants.iter().cloned());
    }

    let mut entry_names = BTreeMap::new();
    let mut entry_definitions = Vec::with_capacity(entries.len());
    for (entry, versions) in &entries {
        let name = format_ident!(
            "_SPARK_CONFIG_ENTRY_V{}_{}",
            versions[0].replace('.', "_"),
            key_const_name(&entry.key),
        );
        for version in versions {
            entry_names.insert(((*version).to_string(), entry.key.clone()), name.clone());
        }
        let doc = if entry.doc.is_empty() {
            "(Missing documentation)"
        } else {
            &entry.doc
        };
        let entry = entry_to_token_stream(entry);
        entry_definitions.push(quote! {
            #[doc = #doc]
            static #name: SparkConfigEntry<'static> = #entry;
        });
    }

    let config_maps = configs
        .iter()
        .map(|(version, config)| {
            let name = format_ident!("SPARK_CONFIG_V{}", version.replace('.', "_"));
            let macro_name = format_ident!("spark_config_map_v{}", version.replace('.', "_"));
            let map_entries = config.entries.iter().map(|entry| {
                let key = &entry.key;
                let entry_name = &entry_names[&((*version).to_string(), key.clone())];
                quote! { #key => &#entry_name, }
            });
            // We define the map in a separate macro to avoid slowing down the IDE
            // when previewing the definitions of the versioned config maps.
            quote! {
                macro_rules! #macro_name {
                    () => { phf::phf_map! { #(#map_entries)* } }
                }

                pub static #name: phf::Map<&'static str, &'static SparkConfigEntry<'static>> =
                    #macro_name!();
            }
        })
        .collect::<Vec<_>>();

    let tokens = quote! {
        #[derive(Debug, Clone, PartialEq)]
        pub struct SparkConfigEntry<'a> {
            pub key: &'a str,
            pub default_value: Option<&'a str>,
            pub alternatives: &'a [&'a str],
            pub fallback: Option<&'a str>,
            pub is_static: bool,
            pub deprecated: Option<SparkConfigNotice<'a>>,
            pub removed: Option<SparkConfigNotice<'a>>,
        }

        #[derive(Debug, Clone, PartialEq)]
        pub struct SparkConfigNotice<'a> {
            pub version: &'a str,
            pub comment: &'a str,
        }

        pub struct SparkConfigKey;

        impl SparkConfigKey {
            #(#keys)*
        }

        #(#entry_definitions)*

        #(#config_maps)*
    };

    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);
    std::fs::write(
        out_dir.join("spark_config.rs"),
        prettyplease::unparse(&syn::parse2(tokens)?),
    )?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    build_proto()?;
    build_spark_config(&["3.5", "4.0", "4.1", "4.2", "4.3"])?;
    Ok(())
}
