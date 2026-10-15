import requests
import os
import time
import pendulum
import pandas as pd
from datetime import datetime
from databricks.sdk.runtime import dbutils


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

            last_load_date_tz = last_load_date.isoformat()  # Convert to string so it can be used in the json payload

            filter_list.append({'timestamp': 'last_edited_time',
                                'last_edited_time': {'after': last_load_date_tz}
                               })

        # Extract transactions not used as template or with status 'Предстои'.
        # They have missing values and aren't used as a typical transaction.
        if db_id == transaction_db_id:

            filter_list.append({
                                'and': [
                                        {'property': 'Template' ,
                                         'checkbox': {'does_not_equal': True}
                                        } ,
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

                # Check for 429 (Rate Limit) or 504 (Timeout) error
                if response.status_code in [429, 504]:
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


def get_last_load_date(bronze_table_name, spark) -> datetime:
    """
    Extract the maximum value of column LOAD_DATE from budget_manager_dwh database.

    Args:
        bronze_table_name (str): The name of the target schema and table for the data load.
        spark: The Spark session object.

    Returns:
        datetime: The date and the time when the last data load was done.
    """

    # Get the last load date from the database
    query = f'select max(load_date) from {bronze_table_name}'

    try:
        df = spark.sql(query)

    except (pd.errors.DatabaseError) as e:
        print(f'Error: Could not query {bronze_table_name}. Details: {e}')
        raise

    last_load_date = df.collect()[0][0]

    return last_load_date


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
    PostgreSQL raw insertion, and the hard-delete audit synchronization. It relies on injected
    mapping functions and filters to remain completely agnostic to the specific table being processed.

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
        dict: A payload containing the HTTP status code, run_id, and a success message.
    """

    ### ===============================================
    ### Set variables
    ### ===============================================

    pipeline_start_time = job_start_time
    print(f"Pipeline start time: {pipeline_start_time}")

    # If it's an ISO timestamp (contains a 'T'), parse and format it.
    # Otherwise, assume it's already a formatted number.
    if isinstance(pipeline_start_time, str) and 'T' in pipeline_start_time:
        run_id = int(pendulum.parse(pipeline_start_time).in_tz('Europe/Sofia').format('YYYYMMDDHHmmss'))
    else:
        run_id = pipeline_start_time

    # Get the last load date from the bronze table
    last_load_date = get_last_load_date(bronze_table_name, spark)

    ### DEV: Manually set last_load_date to 1990-01-01 to force a full load for testing
    last_load_date = pendulum.datetime(1990, 1, 1, tz='UTC')

    if not last_load_date:
        is_initial_load = True
        print(f'No previous loads found in {bronze_table_name}. Preparing for full load.')
    else:
        is_initial_load = False
        print(f'Last load date = {last_load_date} UTC. Preparing for incremental load.')

    ### ===============================================
    ### Load new data
    ### ===============================================

    # Extract ONLY NEW data, no filters
    new_data = get_data(ntn_table_id, subcategory_db_id, transaction_db_id, last_load_date, filter_cols=new_data_filter)

    print(f'Extracted {len(new_data)} new rows from Notion.')

    # Extract and name only the needed columns
    new_data_list = []

    for i, item in enumerate(new_data):
        new_data_list.append(map_all_data(item))

    # Create pandas dataframe
    new_data_df = pd.DataFrame(new_data_list)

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
            file_path=f"{notion_table_name}/{run_id}_{notion_table_name}.csv"
        )

        print(f'Loaded {len(new_data_df)} rows into {notion_table_name}/{run_id}_{notion_table_name}.csv')
    else:
        print('No new data to load.')

    ### ===============================================
    ### Extract and load IDs
    ### ===============================================

    # # Extracting all the records in the table, but only one column,
    # # so we can get the id (it's outside of the properties/columns list).
    # # Then we use the the audit list of IDs to find and delete the missing rows
    # # in the raw schema's tables.

    # # Extract ALL data, filtered Name column
    # filtered_data = get_data(ntn_table_id, last_load_date=None, filter_cols=id_cols_filter)

    # print(f'Extracted {len(filtered_data)} filtered rows from Notion.')

    # filtered_data_df = []

    # for i, item in enumerate(filtered_data):
    #     filtered_data_df.append(map_filtered_data(item))


    ### ===============================================
    ### Delete missing data in the source from the target
    ### ===============================================

    # # Create pandas dataframe
    # filtered_df = pd.DataFrame(filtered_data_df)

    # # Call delete function and capture the result
    # deleted_count = del_missing_data(pg_schema, bronze_table_name, filtered_df, engine)

    # print(f'Deleted {deleted_count} rows from {pg_schema}.{bronze_table_name}!')

    # # Write the deleted count to sys_etl_stats table
    # # upsert_into_stats(engine, deleted_count, run_id, run_date, dag_name, task_name, column='raw_deleted')

    # return {
    #         'statusCode': 200,
    #         'run_id': run_id,
    #         'body': f'{bronze_table_name} extraction and load completed successfully!'
    #     }
