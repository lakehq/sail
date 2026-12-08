# SPDX-License-Identifier: Apache-2.0

from pyspark.sql.types import IntegerType, StructField, StructType
from pytest_bdd import scenarios, when

from pysail.tests._dev.spark.dataframe.udt import PythonPoint, PythonPointUDT

scenarios("features")


@when("dataframe with python UDT", target_fixture="dataframe")
def dataframe_with_python_udt(spark):
    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("point", PythonPointUDT()),
        ]
    )
    return spark.createDataFrame([(1, PythonPoint(3.0, 4.0)), (2, None)], schema).orderBy("id")
