import argparse

def get_pipeline_args():
    """
    Parses command-line arguments for the Notion data extraction pipeline.

    Returns:
        argparse.Namespace: A namespace containing the parsed arguments.
    """

    # Initialize the parser
    parser = argparse.ArgumentParser(description='Extract Notion Data.')

    # Define the exact keys that will be passed to the script as command-line arguments
    parser.add_argument('--catalog_name', help='Catalog Name')
    parser.add_argument('--s3_bucket_name', help='S3 Bucket Name')
    parser.add_argument('--notion_db_id_account', help='Notion DB ID Account')
    parser.add_argument('--notion_db_id_year', help='Notion DB ID Year')
    parser.add_argument('--notion_db_id_month', help='Notion DB ID Month')
    parser.add_argument('--notion_db_id_category', help='Notion DB ID Category')
    parser.add_argument('--notion_db_id_subcategory', help='Notion DB ID Subcategory')
    parser.add_argument('--notion_db_id_budget', help='Notion DB ID Budget')
    parser.add_argument('--notion_db_id_transaction', help='Notion DB ID Transaction')
    parser.add_argument('--job_start_time', help='Job Start Time')

    # Parse them
    args = parser.parse_args()

    return args