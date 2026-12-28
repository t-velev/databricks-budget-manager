from src.ntn_utils import run_full_extraction_pipeline
from src.cli_parser import get_pipeline_args

args = get_pipeline_args()

### ===============================================
### NOTION related variables
### ===============================================

notion_table_name = 'transaction'
transaction_db_id = args.notion_db_id_transaction
subcategory_db_id = args.notion_db_id_subcategory

# A list of notion db columns to be filtered. Empty list filters nothing.
new_data_filter = ['Name', 'Тип', 'Дата', 'Сума', 'Статус', 'Бележка', 'Година', 'Месец', 'Подкатегория', 'Template']

# A list of notion db column names to be filtered. Empty list filters nothing.
id_cols_filter = ['Name']

### ===============================================
### DATABRICKS related variables
### ===============================================

catalog = args.catalog_name
bronze_table_name = f'{catalog}.bronze.{notion_table_name}'

job_start_time = args.job_start_time

### ===============================================
### Function definitions
### ===============================================

def map_all_data(item, load_date):
    """
    Parses a single raw JSON record from the Notion API into a flattened dictionary.

    Extracts specific properties (e.g., id, title, timestamps) and dynamically appends
    a current UTC 'load_date' evaluated at the exact moment of loop execution.

    Args:
        item (dict): A single record (row) payload returned by the Notion API.
        load_date (str): The timestamp when the job started, used for run_id generation.

    Returns:
        dict: A flattened dictionary perfectly mapped to the target raw database schema.
    """

    all_data_mapping = {
        'id':                item['id']                                                                                                                                          ,
        'title':             "".join(part["plain_text"] for part in item["properties"]["Name"]["title"])        if item['properties']['Name']['title']                 else None ,
        'type':              item['properties']['Тип']['select']['name']                                        if item['properties']['Тип']['select']                 else None ,
        'date':              item['properties']['Дата']['date']['start']                                        if item['properties']['Дата']['date']                  else None ,
        'amount':            item['properties']['Сума']['number']                                                                                                                ,
        'status':            item['properties']['Статус']['select']['name']                                     if item['properties']['Статус']['select']              else None ,
        'note':              ''.join(part['plain_text'] for part in item['properties']['Бележка']['rich_text']) if item['properties']['Бележка']['rich_text']          else None ,
        'year_id':           item['properties']['Година']['relation'][0]['id']                                  if item['properties']['Година']['relation']            else None ,
        'month_id':          item['properties']['Месец']['relation'][0]['id']                                   if item['properties']['Месец']['relation']             else None ,
      # 'category_id':       item['properties']['Категория']['rollup']['array'][0]['relation'][0]['id']         if item['properties']['Категория']['rollup']['array']  else None ,  # Notion's Lazy API can't fetch all rollup values
        'subcategory_id':    item['properties']['Подкатегория']['relation'][0]['id']                            if item['properties']['Подкатегория']['relation']      else None ,
      # 'account_id':        item['properties']['Сметка']['rollup']['array'][0]['relation'][0]['id']            if item['properties']['Сметка']['rollup']['array']     else None ,  # Notion's Lazy API can't fetch all rollup values
        'is_template':       item['properties']['Template']['checkbox']                                                                                                          ,
        'created_time':      item['created_time']                                                                                                                                ,
        'last_edited_time':  item['last_edited_time']                                                                                                                            ,
        'load_date':         load_date
        }

    return all_data_mapping


def map_filtered_data(item, load_date):
    """
    Parses a 'skinny' JSON record from the Notion API for the hard-delete audit process.

    Extracts only the essential fields (id, title) required to verify which
    records currently exist in the source system without pulling heavy payloads.

    Args:
        item (dict): A single record (row) payload returned by the Notion API.
        load_date (str): The timestamp when the job started, used for run_id generation.

    Returns:
        dict: A flattened dictionary mapped for the notion_audit_ids table.
    """

    filtered_data_mapping = {
        'id':          item['id'],
        'title':       "".join(part["plain_text"] for part in item["properties"]["Name"]["title"]) if item['properties']['Name']['title'] else None,
        'source_name': notion_table_name,
        'load_date':   load_date
        }

    return filtered_data_mapping


### ===============================================
### Call the main extract function in ntn_utils.py
### ===============================================

run_full_extraction_pipeline(
    spark,
    notion_table_name,
    transaction_db_id,
    subcategory_db_id,
    transaction_db_id,
    catalog,
    job_start_time,
    bronze_table_name,
    map_all_data,
    map_filtered_data,
    new_data_filter,
    id_cols_filter,
)
