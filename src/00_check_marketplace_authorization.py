# Databricks notebook source
# MAGIC %md
# MAGIC Check the release-controlled provider grant and operator setting without
# MAGIC opening the Marketplace catalog or reading any tables.

# COMMAND ----------

from marketplace_authorization import marketplace_authorized

authorized = marketplace_authorized(dbutils.widgets)
dbutils.jobs.taskValues.set(key="authorized", value="true" if authorized else "false")
print(
    "Marketplace authorization verified."
    if authorized
    else "Marketplace processing skipped. A current provider grant and operator approval are required."
)
