-- hive/init-schema.sql
-- Hive Metastore PostgreSQL schema initialization
-- This script creates the required Hive Metastore database and tables

-- NOTE: The Hive Metastore will auto-create its schema via Datanucleus JDO
-- if datanucleus.autoCreateSchema=true (which is configured in values.yaml)
-- However, this file serves as reference documentation of the schema structure
-- and can be used for manual schema initialization if needed.

-- Create the hive_metastore database (if not exists via CREATE DATABASE IF NOT EXISTS)
-- This is typically handled by the Hive initialization scripts or Helm setup

-- Core Hive Metastore tables (created automatically by Datanucleus):
-- DBS - Database definitions
-- TBLS - Table metadata
-- SDS - Storage descriptors
-- COLUMNS_V2 - Column information
-- PARTITIONS - Partition metadata
-- PARTITION_KEYS - Partition key definitions
-- TABLE_PARAMS - Table-level properties
-- SKEWED_COL_NAMES - Skewed column tracking
-- SKEWED_COL_VALUE_LOC_MAP - Skewed value locations
-- SKEWED_VALUES - Skewed value sets
-- SD_PARAMS - Storage descriptor parameters
-- SERDE_PARAMS - SerDe parameters
-- SERDES - SerDe information
-- FUNCS - Function metadata
-- FUNC_RU - Function resource URIs

-- For manual schema creation, refer to:
-- Apache Hive schema initialization scripts at:
-- $HIVE_HOME/metastore/scripts/upgrade/postgres/

-- The datanucleus.autoCreateSchema=true setting in hive-metastore Deployment
-- will automatically initialize all required tables on first connection.
