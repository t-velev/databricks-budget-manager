import pyspark.sql.functions as sf
from pyspark import pipelines as dp

catalog = spark.conf.get("CATALOG_NAME")

# Quarantined table schema
quarantined_schema = """
    id              STRING,
    title           STRING,
    table_name      STRING,
    load_date       TIMESTAMP,
    quarantined_at  TIMESTAMP,
    failed_rules    ARRAY<STRING>,
    failed_record   STRING
"""

quarantined_table = f'{catalog}.silver.quarantined_records'

# Create the quarantine table
dp.create_streaming_table(name=quarantined_table, schema=quarantined_schema)

# Notion tables whose quarantined records are stored here
notion_tables = [
    'account',
    'category',
    'subcategory',
    'year',
    'month',
    'budget',
    'transaction'
]

# Register an append flow for each Notion table
for notion_table_name in notion_tables:

    @dp.append_flow(
        name=f'append_quarantined_{notion_table_name}',
        target=quarantined_table
    )
    def append_quarantined_records(notion_table_name=notion_table_name):
        return (
            spark.readStream.table(f'{notion_table_name}_check_expectations')
                .filter('is_quarantined = true')
                .withColumn('failed_record', sf.struct('*'))
                .select(
                    sf.col('id'),
                    sf.col('title'),
                    sf.lit(notion_table_name).alias('table_name'),
                    sf.col('load_date'),
                    sf.current_timestamp().alias('quarantined_at'),
                    sf.col('failed_rules'),
                    sf.to_json(sf.col('failed_record'), {'ignoreNullFields': 'false', 'pretty': 'true'}).alias('failed_record')
                )
        )
