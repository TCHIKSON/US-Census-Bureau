from pyspark.sql import SparkSession, functions as F
from common import AJUSTEMENTS, appliquer_inflation

# Test unitaire local : correction d'inflation (dollars constants) via ADJINC/ADJHSG.
spark = SparkSession.builder.master("local[2]").appName("test_inflation").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Verifie le mapping : revenus -> ADJINC, valeur du logement -> ADJHSG.
assert set(AJUSTEMENTS["person"].values()) == {"ADJINC"}, AJUSTEMENTS["person"]
assert AJUSTEMENTS["housing"]["hh_income"] == "ADJINC"
assert AJUSTEMENTS["housing"]["home_value"] == "ADJHSG"

# Personne : wage et income multiplies par ADJINC / 1e6 (1010145 -> x1,010145).
person = spark.createDataFrame(
    [(100000.0, 90000.0, "1010145")], ["wage", "income", "ADJINC"])
r = appliquer_inflation(person, "person").first()
assert abs(r["wage"] - 100000.0 * 1.010145) < 1e-3, r["wage"]
assert abs(r["income"] - 90000.0 * 1.010145) < 1e-3, r["income"]
assert "ADJINC" not in person.transform(lambda d: appliquer_inflation(d, "person")).columns, "facteur retire du schema"

# Logement : home_value ajuste par ADJHSG, hh_income par ADJINC.
housing = spark.createDataFrame(
    [(200000.0, 60000.0, "1010145", "1037000")],
    ["home_value", "hh_income", "ADJINC", "ADJHSG"])
h = appliquer_inflation(housing, "housing").first()
assert abs(h["home_value"] - 200000.0 * 1.037000) < 1e-2, h["home_value"]
assert abs(h["hh_income"] - 60000.0 * 1.010145) < 1e-2, h["hh_income"]

print("test_inflation OK : montants ramenes en dollars constants (ADJINC/ADJHSG)")
spark.stop()
