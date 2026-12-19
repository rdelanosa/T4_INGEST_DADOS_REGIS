-- Databricks notebook source
create catalog meu_catalog

-- COMMAND ----------

create schema meu_catalog.landing

-- COMMAND ----------

create volume meu_catalog.landing.olist

-- COMMAND ----------

create volume meu_catalog.landing.postgres

-- COMMAND ----------

neondb_owner
npg_Aqh1cuyMzX8b

-- COMMAND ----------

-- postgresql://neondb_owner:SENHA@ep-bitter-voice-ax3yfhlz-pooler.c-4.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require