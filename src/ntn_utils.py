import requests
import os
import time
import pendulum
import pandas as pd
from datetime import datetime
import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from databricks.sdk.runtime import dbutils
from pyspark.errors import PySparkException


def get_data(db_id: str, subcategory_db_id: str, transaction_db_id: str, last_load_date: datetime, filter_cols: list) -> list[dict]:
    """
    Extract data from specific Notion database.

    Since Notion API has request size limit of 100 rows,
    the function uses pagination variables to make multiple
    API calls untill all data is extracted.

    Args:
        db_id (str): The Notion database id, from which data will be extracted.
        subcategory_db_id (str): The Notion database id for the subcategory table.
        transaction_db_id (str): The Notion database id for the transaction table.
        last_load_date (datetime): The date and the time when the last data load was done.
        filter_cols (list): A list of column names to be filtered and extracted from the Notion database.

    Returns:
        list[dict]: A list with all rows in dictionary form.
    """

    api_key = dbutils.secrets.get(scope="my_secrets", key="notion_api_key")

    headers = {
        'Authorization' : 'Bearer ' + api_key,
        'Content-type' : 'application/json',
        'Notion-Version' : '2022-06-28'
        }

    # Building a string of filters (with column names) to be added to the url
    filter_string = ''

    if filter_cols:
        for col in filter_cols:
            if col == filter_cols[0]:
                filter_string = '?filter_properties[]=' + col
            else:
                filter_string = filter_string + '&filter_properties[]=' + col

        url = f'https://api.notion.com/v1/databases/{db_id}/query' + filter_string
    else:
        url = f'https://api.notion.com/v1/databases/{db_id}/query'

    # Pagination variables to extract all rows
    all_data = []
    has_more = True
    next_cursor = None

    # Loop through all pages
    while has_more == True: # and len(all_data) < 50:  # Capped at 50 during development

        # If it's the heavy subcategory table, only ask for 25 rows at a time to prevent Notion 504 timeouts.
        # Otherwise, use the max 100.
        if db_id == subcategory_db_id:
            payload = {'page_size': 25}
        else:
            payload = {'page_size': 100}  # Notion API request size limit = 100

        # Empty list to hold filters
        filter_list = []

        # Add incremental filter if it exists
        if last_load_date:

            last_load_date_tz = last_load_date.isoformat(sep='T', timespec='minutes')  # Convert to string so it can be used in the json payload

            filter_list.append({'timestamp': 'last_edited_time',
                                'last_edited_time': {'on_or_after': last_load_date_tz}
                               })

        # Extract transactions not used as template or with status 'Предстои'.
        # They have missing values and aren't used as a typical transaction.
        if db_id == transaction_db_id:

            filter_list.append({
                                'and': [
                                        {'property': 'Template' ,
                                         'checkbox': {'does_not_equal': True}
                                        } ,
                                        # Changing a previously loaded transaction back to Предстои implicitly makes it appear deleted.
                                        # Changing it back makes it eligible for revival.
                                        {'property': 'Статус' ,
                                         'select'  : {'does_not_equal': 'Предстои'}
                                        }
                                       ]
                                })

        # Finalize the filters payload
        if filter_list:
            payload['filter'] = {'and': filter_list}

        # Set to continue with the next batch of records if there are such
        if next_cursor:
            payload['start_cursor'] = next_cursor

        max_retries = 3

        for attempt in range(max_retries):  # pragma: no branch (tell pytest-cov to ignore this branch)
            try:
                # Make an API post request
                response = requests.post(url, json=payload, headers=headers, timeout=90)

                # Raise exception if Notion's API returns status <> success
                response.raise_for_status()

            # Catch API HTTP errors (rate_limited, bad_gateway, unauthorized)
            except requests.exceptions.HTTPError as e:

                # Check for 429 (Rate Limit), 502 (Bad Gateway), 503 (Service Unavailable) or 504 (Timeout) error
                # Usually transient issues that worth retrying
                if response.status_code in [429, 502, 503, 504]:
                    if attempt < max_retries - 1:
                        print(f'Notion is busy (Status {response.status_code}). Waiting 20 seconds...')
                        time.sleep(20)
                        continue  # Try again
                    else:
                        print('Max retries reached. Failing script due to API timeout.')
                        raise e
                else:
                    print(f'Fatal API Error: {response.status_code}. Stopping script.')
                    raise e

            # Catch basic connection errors (no internet, DNS failure)
            except requests.exceptions.RequestException as e:

                if attempt < max_retries - 1:
                    print(f'Network error: {e}. Waiting 20 seconds...')
                    time.sleep(20)
                    continue
                else:
                    print('Max retries reached for Network Error. Failing script.')
                    raise e  # Crash the script

            else:
                # If try block succeed:
                # Format response into json and add to list
                data = response.json()
                all_data.extend(data['results'])

                # Update pagination variables
                has_more = data['has_more']
                next_cursor = data['next_cursor']

                # Pause to not overload the API (Rate limit = 3 req/sec)
                time.sleep(0.5)

                # Break out of the retry loop when succeed
                break

    return all_data


def get_last_load_date(bronze_table_name, spark) -> tuple[datetime | None, PySparkException | None]:
    """
    Extract the maximum value of column LOAD_DATE from the bronze table.

    Args:
        bronze_table_name (str): The name of the target schema and table for the data load.
        spark: The Spark session object.

    Returns:
        tuple[datetime | None, PySparkException | None]
    """

    # Initialize query_error to avoid NameErrors
    query_error = None

    # Get the last load date from the bronze table
    query = f"select max(load_date) from {bronze_table_name}"

    try:
        df = spark.sql(query)
        rows = df.collect()
        # Ensure rows exist before extracting
        last_load_date = rows[0][0] if rows else None

    except PySparkException as e:
        query_error = e
        if e.getCondition() == "TABLE_OR_VIEW_NOT_FOUND":
            print(f"Warning: Table {bronze_table_name} does not exist yet. Setting last_load_date to None for INITIAL load.")
            last_load_date = None
        else:
            print(f"PySpark error querying {bronze_table_name}. Details: {e}")
            raise

    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        raise

    return last_load_date, query_error


def load_to_volume(df: pd.DataFrame, catalog: str, schema: str, volume_name: str, file_path: str) -> None:
    """
    Load a Pandas DataFrame to a Databricks Unity Catalog Volume as a CSV file.

    Args:
        df (pd.DataFrame): The data to load.
        catalog (str): The name of the Unity Catalog (e.g., 'databricks_budget_manager').
        schema (str): The name of the schema (e.g., 'bronze').
        volume_name (str): The name of the volume pointing to your new S3 bucket.
        file_path (str): The destination path inside the volume (e.g., 'account/12345_account.csv')

    Returns:
        None
    """

    if df.empty:
        print(f"No data to load to volume for {file_path}.")
        return

    # Construct the absolute path for the Unity Catalog Volume
    volume_root = f"/Volumes/{catalog}/{schema}/{volume_name}"

    # Strip any leading slashes from file_path to avoid path joining issues
    full_path = os.path.join(volume_root, file_path.lstrip('/'))

    # Ensure the target directory exists inside the volume before writing
    try:
        os.makedirs(os.path.dirname(full_path), exist_ok=True)

    except Exception as e:
        print(f"Error creating directories in Volume: {e}")
        raise

    # Write the DataFrame directly to the volume
    try:
        df.to_csv(full_path, index=False)
        print(f"Successfully loaded to {full_path}")

    except Exception as e:
        print(f"Error loading to Volume: {e}")
        raise


def get_ntn_deleted_and_revived_ids(spark, catalog: str, notion_table_name: str, filtered_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Identify deleted and revived record IDs in a bronze Notion table in a single pass.

        A record is classified as:
        - 'deleted': not currently flagged as deleted (or reloaded after deletion) and missing from `filtered_df`.
        - 'revived': currently flagged as deleted (`last_delete_date >= last_load_date`) and present in `filtered_df`.

        Assumes `filtered_df` is unique per (id, source_name). If the bronze table does not exist,
        returns two empty DataFrames with an `id` column.

        Returns:
            tuple[pd.DataFrame, pd.DataFrame]: `(deleted_df, revived_df)`, each containing only the `id` column.
    """

    bronze_table = f"{catalog}.bronze.{notion_table_name}"
    notion_del_table = f"{catalog}.bronze.notion_deleted"

    if spark.catalog.tableExists(bronze_table):

        # Convert pandas df to spark df to be able to create temp view
        # and avoid using spark df to write to S3 in a structure I don't want.
        spark_df = spark.createDataFrame(filtered_df[['id', 'source_name']])

        try:
            spark_df.createOrReplaceTempView('CURRENT_IDS')

            # Query the notion_deleted table only if it exists (there were flagged records in previous runs)
            if spark.catalog.tableExists(notion_del_table):
                del_flagged_sql = f"""
                    select d.id, max(d.load_date) as last_delete_date
                    from   {notion_del_table} d
                    where  d.table_name = '{notion_table_name}'
                    group  by d.id
                """
            else:  # nothing has ever been flagged
                del_flagged_sql = """
                    select cast(null as string) as id, cast(null as timestamp) as last_delete_date
                    where  1 = 0
                """

            # Construct the main query
            query = f"""
                with
                    LATEST_BRONZE as ( select t.id, max(t.load_date) as last_load_date
                                        from  {bronze_table} t
                                        group by t.id
                                      ) ,

                    DEL_FLAGGED   as ( {del_flagged_sql} )

                ---------------------------------------------------------------------------------
                -- MAIN QRY
                ---------------------------------------------------------------------------------
                select l.id,
                       case
                            when f.id is     null and c.id is     null then 'deleted'  -- Not flagged deleted, missing now
                            when f.id is not null and c.id is not null then 'revived'  -- Flagged deleted, present now
                       end as record_type
                       ---
                from   LATEST_BRONZE l
                       LEFT join DEL_FLAGGED f on (f.id = l.id and f.last_delete_date >= l.last_load_date)
                       LEFT join CURRENT_IDS c on (c.id = l.id and c.source_name = '{notion_table_name}')
                       ---
                       where (f.id is     null and c.id is     null)  -- To filter out normal active records
                       or    (f.id is not null and c.id is not null)  -- and already deleted, still missing

            """

            records_spark = spark.sql(query)

            # Converting the spark df back to pandas df
            records_pd = records_spark.toPandas()

        except PySparkException as e:
            print(f"PySpark error while querying bronze schema: {e}")
            raise

        except Exception as e:
            print(f"An unexpected error occurred while querying bronze schema: {e}")
            raise

    else:
        print(f"{bronze_table} does not exist. Skipping deleted and revived checks.")

        # Create an empty DataFrame with the expected schema when the bronze table doesn't exist
        # so downstream .loc filtering doesn't raise KeyError.
        records_pd = pd.DataFrame(columns=['id', 'record_type'])

    # Split the result into two distinct datasets containing only the needed id column
    deleted_df = records_pd.loc[records_pd['record_type'] == 'deleted', ['id']]
    revived_df = records_pd.loc[records_pd['record_type'] == 'revived', ['id']]

    return (deleted_df, revived_df)


def extract_revived_from_notion(revived_records_df: pd.DataFrame) -> list:
    """Extracts full Notion page payloads for previously archived/revived records.

    Iterates over page IDs in revived_records_df['id'] and fetches each page
    via the Notion REST API.

    Retries transient failures (HTTP 429/504 and requests.RequestException) up
    to three times with a 20-second backoff, and pauses 0.5 seconds between
    successful requests to stay within rate limits.

    Args:
        revived_records_df: DataFrame containing an id column of Notion page
                            identifiers to fetch.

    Returns:
        list[dict]: Parsed JSON page objects returned by Notion, in iteration
                    order.

    Raises:
        KeyError: If revived_records_df does not contain an id column.
        requests.exceptions.HTTPError: If Notion returns a non-retryable HTTP
                                       error or retries are exhausted on 429/504.
        requests.exceptions.RequestException: If a network error persists after
                                              all retry attempts.
        RuntimeError: If Databricks secrets retrieval fails (for example,
                      missing scope or key in dbutils.secrets).
    """

    api_key = dbutils.secrets.get(scope="my_secrets", key="notion_api_key")

    headers = {
        'Authorization' : 'Bearer ' + api_key,
        'Content-type' : 'application/json',
        'Notion-Version' : '2022-06-28'
        }

    all_data = []

    for page_id in revived_records_df['id']:

        url = f"https://api.notion.com/v1/pages/{page_id}"

        max_retries = 3

        for attempt in range(max_retries):  # pragma: no branch (tell pytest-cov to ignore this branch)
            try:
                # Make an API get request
                response = requests.get(url, headers=headers, timeout=90)

                # Raise exception if Notion's API returns status <> success
                response.raise_for_status()

            # Catch API HTTP errors (rate_limited, bad_gateway, unauthorized)
            except requests.exceptions.HTTPError as e:

                # Check for 429 (Rate Limit), 502 (Bad Gateway), 503 (Service Unavailable) or 504 (Timeout) error
                # Usually transient issues that worth retrying
                if response.status_code in [429, 502, 503, 504]:
                    if attempt < max_retries - 1:
                        print(f'Notion is busy (Status {response.status_code}). Waiting 20 seconds...')
                        time.sleep(20)
                        continue  # Try again
                    else:
                        print('Max retries reached. Failing script due to API timeout.')
                        raise e
                else:
                    print(f'Fatal API Error: {response.status_code}. Stopping script.')
                    raise e

            # Catch basic connection errors (no internet, DNS failure)
            except requests.exceptions.RequestException as e:

                if attempt < max_retries - 1:
                    print(f'Network error: {e}. Waiting 20 seconds...')
                    time.sleep(20)
                    continue
                else:
                    print('Max retries reached for Network Error. Failing script.')
                    raise e  # Crash the script

            else:
                # If try block succeed:
                # Format response into json and add to list
                data = response.json()
                all_data.extend([data])

                # Pause to not overload the API (Rate limit = 3 req/sec)
                time.sleep(0.5)

                # Break out of the retry loop when succeed
                break

    return all_data


def run_full_extraction_pipeline(
    spark,
    notion_table_name,
    ntn_table_id,
    subcategory_db_id,
    transaction_db_id,
    catalog,
    job_start_time,
    bronze_table_name,
    map_all_data,
    map_filtered_data,
    new_data_filter,
    id_cols_filter,
):
    """
    Orchestrates the end-to-end extraction and load process for a single Notion database.

    This function acts as the central 'Hub', executing the extraction, mapping, S3 Data Lake load,
    Databricks bronze layer raw insertion, and the hard-delete audit synchronization.
    It relies on injected mapping functions and filters to remain completely agnostic to the specific
    table being processed.

    Args:
        spark: The Spark session object.
        notion_table_name (str): The name of the Notion table being processed.
        ntn_table_id (str): The Notion database ID for the main table.
        subcategory_db_id (str): The Notion database ID for the subcategory table.
        transaction_db_id (str): The Notion database ID for the transaction table.
        catalog (str): The Unity Catalog name for Databricks.
        job_start_time (datetime): The timestamp when the job started, used for run_id generation.
        bronze_table_name (str): The target bronze table name in Databricks.
        map_all_data (function): A function to map all extracted data to the raw schema.
        map_filtered_data (function): A function to map filtered data for hard-delete audit.
        new_data_filter (list): A list of column names to filter new data extraction from Notion.
        id_cols_filter (list): A list of column names to filter IDs for hard-delete audit.

    Returns:
        None.
    """

    ### ===============================================
    ### Set variables
    ### ===============================================

    pipeline_start_time = job_start_time
    print(f"Pipeline start time: {pipeline_start_time} UTC")

    # If it's an ISO timestamp (contains a 'T'), parse and format it.
    # Otherwise, assume it's already a formatted number.
    if isinstance(pipeline_start_time, str) and 'T' in pipeline_start_time:
        run_id = int(pendulum.parse(pipeline_start_time).in_tz('Europe/Sofia').format('YYYYMMDDHHmmss'))
    else:
        run_id = pipeline_start_time

    # Get the last load date from the bronze table
    last_load_date, query_error = get_last_load_date(bronze_table_name, spark)

    ### DEV: Manually set last_load_date to 1990-01-01 to force a full load for testing
    # last_load_date = pendulum.datetime(1990, 1, 1, tz='UTC')

    if not last_load_date:
        if query_error and query_error.getCondition() == "TABLE_OR_VIEW_NOT_FOUND":
            print(f'Table {bronze_table_name} does not exist. Setting is_initial_load = True for INITIAL load.')
        else:
            print(f'Table {bronze_table_name} is empty. Setting is_initial_load = True for INITIAL load.')
        is_initial_load = True
    else:
        is_initial_load = False
        print(f'Last load date = {last_load_date} UTC. Preparing for INCREMENTAL load.')

    ### ===============================================
    ### Load new data
    ### ===============================================

    # Extract ONLY NEW data, no filters
    new_data = get_data(ntn_table_id, subcategory_db_id, transaction_db_id, last_load_date, filter_cols=new_data_filter)
    print(f'Extracted {len(new_data)} new rows from Notion.')

    # Extracting ALL the records in the table, but only one column, so we can get the id (it's outside of the properties/columns list).
    # Then we use the the audit list of IDs to find the missing rows in the raw schema's tables, and write them as csv.
    filtered_data = get_data(ntn_table_id, subcategory_db_id, transaction_db_id, last_load_date=None, filter_cols=id_cols_filter)
    print(f'Extracted {len(filtered_data)} filtered rows from Notion.')

    # Extract and name only the needed columns
    new_data_list = []
    for i, item in enumerate(new_data):
        new_data_list.append(map_all_data(item, pipeline_start_time))

    filtered_data_list = []
    for i, item in enumerate(filtered_data):
        filtered_data_list.append(map_filtered_data(item, pipeline_start_time))

    # Create pandas dataframes
    new_data_df = pd.DataFrame(new_data_list)
    filtered_df = pd.DataFrame(filtered_data_list)

    # Empty DataFrames to hold deleted and revived records and prevent NameError if filtered_df is empty
    deleted_records_df = pd.DataFrame()
    revived_records_df = pd.DataFrame()

    if not filtered_df.empty:

        deleted_records_df, revived_records_df = get_ntn_deleted_and_revived_ids(spark, catalog, notion_table_name, filtered_df)

        if not deleted_records_df.empty:
            # Add new columns directly in-place
            deleted_records_df['table_name'] = notion_table_name
            deleted_records_df['load_date'] = pipeline_start_time

            # Select and reorder the columns
            deleted_records_df = deleted_records_df[["id", "table_name", "load_date"]]

            # Check to ensure that there aren't unusual amount of flagged deletions compared to the live records.
            n_live = len(filtered_df)
            n_ghosts = len(deleted_records_df)

            if n_ghosts > 5 and n_ghosts > 0.30 * n_live:
                raise RuntimeError(
                    f"{notion_table_name}: refusing to flag {n_ghosts} deletions "
                    f"({n_ghosts} vs {n_live} live IDs). Possible incomplete audit."
                )

        if not revived_records_df.empty:
            revived_records_list = extract_revived_from_notion(revived_records_df)
            print(f'Extracted {len(revived_records_list)} revived rows from Notion.')

            revived_data_list = []
            for i, item in enumerate(revived_records_list):
                revived_data_list.append(map_all_data(item, pipeline_start_time))

            revived_records_df = pd.DataFrame(revived_data_list)

        # Deduplicate: When a deleted Notion page is revived and edited
        # before the pipeline extract, it shows up both as new and revived.
        new_and_revived_df = pd.concat([new_data_df, revived_records_df], ignore_index=True).drop_duplicates(keep='last')
        new_data_df = new_and_revived_df  # For clarity


    # Load the new data to Databricks external volume (S3)
    if not new_data_df.empty:
        # If it's the initial load, reset the created_time and last_edited_time to 1990-01-01 for all records.
        # The reason is that the last_edited_time is not correct for most of the records due to copy-paste of the Notion database from the original source.
        # This will allow to have a clean slate for future incremental loads.
        if is_initial_load:
            reset_date = pendulum.datetime(1990, 1, 1, tz='UTC')
            new_data_df[['created_time', 'last_edited_time']] = reset_date

        load_to_volume(
            df=new_data_df,
            catalog=catalog,
            schema='bronze',
            volume_name='aws-notion-raw',
            file_path=f"raw/{notion_table_name}/{run_id}_{notion_table_name}.csv"
        )
        print(f'Loaded {len(new_data_df)} rows into {notion_table_name}/{run_id}_{notion_table_name}.csv')
    else:
        print('No new Notion data to load.')


    if not filtered_df.empty:
        load_to_volume(
            df=filtered_df,
            catalog=catalog,
            schema='bronze',
            volume_name='aws-notion-raw',
            file_path=f"audit/{notion_table_name}_audit/{run_id}_{notion_table_name}_audit.csv"
        )
        print(f'Loaded {len(filtered_df)} rows into audit/{notion_table_name}_audit/{run_id}_{notion_table_name}_audit.csv')
    else:
        print('No AUDIT records to load.')


    if not deleted_records_df.empty:
            load_to_volume(
                df=deleted_records_df,
                catalog=catalog,
                schema='bronze',
                volume_name='aws-notion-raw',
                file_path=f"deleted/{run_id}_{notion_table_name}_deleted.csv"
            )
            print(f'Loaded {len(deleted_records_df)} rows into deleted/{run_id}_{notion_table_name}_deleted.csv')
    else:
        print('No DELETED records to load.')

    if not revived_records_df.empty:
            load_to_volume(
                df=revived_records_df,
                catalog=catalog,
                schema='bronze',
                volume_name='aws-notion-raw',
                file_path=f"revived/{run_id}_{notion_table_name}_revived.csv"
            )
            print(f'Loaded {len(revived_records_df)} rows into revived/{run_id}_{notion_table_name}_revived.csv')
    else:
        print('No REVIVED records to load.')
