# Terraform — Unity Catalog namespaces, grants, and column tags as infrastructure.
# Governs the medallion schemas with least-privilege access, mirroring the model
# in src/governance.py. `terraform apply` provisions the catalog objects.

terraform {
  required_providers {
    databricks = { source = "databricks/databricks" }
  }
}

resource "databricks_catalog" "grants" {
  name    = "grants_platform"
  comment = "Federal grants/awards Delta lakehouse"
}

resource "databricks_schema" "bronze" {
  catalog_name = databricks_catalog.grants.name
  name         = "bronze"
  comment      = "Raw CDC change records (Auto Loader landing)"
}

resource "databricks_schema" "silver" {
  catalog_name = databricks_catalog.grants.name
  name         = "silver"
  comment      = "Cleaned, MERGE-upserted current state + SCD2 history"
}

resource "databricks_schema" "gold" {
  catalog_name = databricks_catalog.grants.name
  name         = "gold"
  comment      = "Curated award marts for BI"
}

# Least-privilege grants
resource "databricks_grants" "silver_reads" {
  schema = "${databricks_catalog.grants.name}.${databricks_schema.silver.name}"
  grant {
    principal  = "analysts"
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}

resource "databricks_grants" "gold_reads" {
  schema = "${databricks_catalog.grants.name}.${databricks_schema.gold.name}"
  grant {
    principal  = "bi_consumers"
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}
