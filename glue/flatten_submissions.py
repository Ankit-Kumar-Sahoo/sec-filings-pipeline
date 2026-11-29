import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node submissions_json
submissions_json_node1795926077225 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://sec-filings-pipeline-g03-ankit/raw/api/submissions/"], "recurse": True}, transformation_ctx="submissions_json_node1795926077225")

# Script generated for node filing_history
SqlQuery0 = '''
SELECT lpad(cast(s.cik AS string), 10, '0') AS cik,
       f.accessionNumber    AS accession_number,
       f.form               AS form,
       f.filingDate         AS filing_date,
       f.reportDate         AS report_date,
       f.acceptanceDateTime AS acceptance_datetime,
       f.isXBRL             AS is_xbrl,
       f.primaryDocument    AS primary_document
FROM myDataSource s
LATERAL VIEW inline(arrays_zip(
    s.filings.recent.accessionNumber, s.filings.recent.form,
    s.filings.recent.filingDate, s.filings.recent.reportDate,
    s.filings.recent.acceptanceDateTime, s.filings.recent.isXBRL,
    s.filings.recent.primaryDocument)) f
  AS accessionNumber, form, filingDate, reportDate,
     acceptanceDateTime, isXBRL, primaryDocument
'''
filing_history_node1795927609076 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"myDataSource":submissions_json_node1795926077225}, transformation_ctx = "filing_history_node1795927609076")

# Script generated for node company_profile
SqlQuery1 = '''
SELECT lpad(cast(cik AS string), 10, '0') AS cik,
       name,
       sic,
       sicDescription           AS sic_description,
       fiscalYearEnd            AS fiscal_year_end,
       stateOfIncorporation     AS state_of_incorporation,
       concat_ws(',', tickers)  AS tickers,
       concat_ws(',', exchanges) AS exchanges,
       entityType               AS entity_type,
       category
FROM myDataSource
'''
company_profile_node1795927044858 = sparkSqlQuery(glueContext, query = SqlQuery1, mapping = {"myDataSource":submissions_json_node1795926077225}, transformation_ctx = "company_profile_node1795927044858")

# Script generated for node submissions_filings_parquet
submissions_filings_parquet_node1795928044019 = glueContext.write_dynamic_frame.from_options(frame=filing_history_node1795927609076, connection_type="s3", format="glueparquet", connection_options={"path": "s3://sec-filings-pipeline-g03-ankit/raw/api_flat/submissions_filings/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="submissions_filings_parquet_node1795928044019")

# Script generated for node submissions_company_parquet
submissions_company_parquet_node1795927786375 = glueContext.write_dynamic_frame.from_options(frame=company_profile_node1795927044858, connection_type="s3", format="glueparquet", connection_options={"path": "s3://sec-filings-pipeline-g03-ankit/raw/api_flat/submissions_company/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="submissions_company_parquet_node1795927786375")

job.commit()