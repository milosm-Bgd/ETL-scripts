
/*
This is a perfect example of a legacy stored procedure, and it's a good candidate for a dbt migration story. 
It is complex, has multiple dependent steps, mixes different update patterns, and includes procedural elements. 
It's a goldmine for demonstrating the value of a modern data stack.

The High-Level Strategy: From Black Box to Glass Box

History on stored procedure: Well made on legacy system way of doing stored procedure very complex stored procedure, spUpdateDimSalesForceRestaurantAndDimFingerprint, that was responsible for synchronizing our core dimensions. It was like a 'black box'—it either succeeded or failed, and debugging it was difficult. It also caused locking issues by disabling and enabling foreign key constraints. I prototyped a migration to dbt to transform this into a transparent, modular, and idempotent data pipeline.

The Migration : Deconstructing the Stored Procedure into dbt Models 

*/

/*
Point 1: Eliminating Procedural Steps and Embracing Declarative Models

The first thing I did was eliminate the procedural aspects. The original stored procedure used ALTER TABLE ... NOCHECK CONSTRAINT to disable foreign keys, which is a risky practice that can lead to data integrity issues if the job fails midway. It also used a transaction block (BEGIN TRAN...COMMIT TRAN) to manage the entire multi-step process.

In dbt, this is all handled automatically and more safely. Each model runs in its own transaction, and dependencies are managed declaratively through ref functions, not by manually disabling constraints. The entire dbt run is atomic.
*/


 Point 2: Deconstructing the MERGE Statements into Modular dbt Models

The core of the stored procedure consisted of three large and complex MERGE statements. 
I broke each of these down into its own set of dbt models, creating a clear and testable dependency graph.


1. Migrating the DimSalesForceBrand MERGE:


The first MERGE statement updated the DimSalesForceBrand table. I rebuilt this using a staging model and a final incremental model.

path:models/staging/salesforce/stg_salesforce_brand_profile.sql

-- This model just selects and cleans the source BrandProfile data

select
    Id as brand_profile_id,
    BrandName as brand_name,
    RestaurantSegment as restaurant_segment,
    -- Encapsulate the CASE statement logic directly in the staging model
    case
        when DiningGroupSegment is null and RestaurantSegment in ('QSR', 'FAST CASUAL') then 'LSR'
        when DiningGroupSegment is null and RestaurantSegment in ('MIDSCALE', 'UPSCALE', 'FINE DINING', 'CASUAL') then 'FSR'
        else DiningGroupSegment
    end as dining_group_segment,
    PrimaryCuisine as primary_cuisine,
    try_cast(CateringAmountThreshold as decimal(18, 4)) as catering_amount_threshold,
    try_cast(LargeEventThreshold as decimal(18, 4)) as large_event_threshold
from {{ source('salesforce', 'BrandProfile') }}
where nullif(BrandName, '') is not null



path: models/marts/dim_salesforce_brand.sql


{{
    config(
        materialized='incremental',
        unique_key='brand_profile_id'
    )
}}

-- This final model is now much simpler. It just selects from the staging model.
-- dbt handles the INSERT vs UPDATE logic automatically based on the unique_key.
select
    brand_profile_id,
    brand_name,
    restaurant_segment,
    dining_group_segment,
    primary_cuisine,
    catering_amount_threshold,
    large_event_threshold
from {{ ref('stg_salesforce_brand_profile') }}


Benefit:  Migrating the complex business logic (CASE statement) and encapsulate it in a clean, reusable staging model. 
	  Replacing a complex MERGE statement with a simple incremental materialization, which is a huge dbt selling point.


2. Migrating the DimSalesForceRestaurant MERGE:

The second, and most complex, MERGE statement built the main restaurant dimension. It had complex logic for cleaning ZIP codes and joining multiple tables. 
I broke this down into several intermediate models.


path: models/intermediate/int_sfsync_cleaned.sql

-- An intermediate model to clean up the complex Zip Code logic once
select
    *,
    case
        when len(BillingZipPostalCode) = 10 and BillingZipPostalCode like '%-%'
        then substring(BillingZipPostalCode, 1, charindex('-', BillingZipPostalCode) - 1)
        when len(BillingZipPostalCode) = 4
        then right(concat('00000', coalesce(BillingZipPostalCode, '')), 5)
        else BillingZipPostalCode
    end as cleaned_zip_code
from {{ source('salesforce', 'SfSync') }}

models/marts/dim_salesforce_restaurant.sql


{{
    config(
        materialized='incremental',
        unique_key='sf_key'
    )
}}

-- This model now builds the final restaurant dimension, referencing our cleaned-up sources
select
    s.AccountID as sf_key,
    s.GUID,
    s.AccountName as account_name,
    coalesce(dzc.geographyID, 0) as geography_id,
    s.BillingAddressLine1 as billing_address,
    -- ... all other columns from the original query ...
    coalesce(b.salesforce_brand_id, 0) as salesforce_brand_id
from {{ ref('int_sfsync_cleaned') }} as s
left join {{ ref('dim_salesforce_brand') }} as b on s.BrandProfileId = b.brand_profile_id
left join {{ source('dwhs', 'DimZIPCodes') }} as dzc on s.cleaned_zip_code = dzc.ZipCode

Benefit: This demonstrates a key dbt principle: breaking down complexity. Instead of one giant query, you have a chain: source -> intermediate cleaning -> final dimension. 
This is far more readable and easier to debug. We can replace a MERGE that includes WHEN NOT MATCHED BY SOURCE THEN DELETE with dbt's incremental logic, which is a more standard and safer approach.

3. Migrating the DimFingerprint MERGE:

This would follow the exact same pattern: create a staging model for PosFingerprints and then a final incremental model for dim_fingerprint that joins to dim_salesforce_restaurant to get the SFRestaurantKey.

Point 3: Replacing Final UPDATE Statements

Finally, the stored procedure ended with several UPDATE statements to back-fill keys, like updating FactTransaction and DimSalesForceRestaurant with parent keys. 
This is an anti-pattern in modern analytics because it mutates existing data and can be slow and hard to track.

In dbt, we handle this declaratively. The model for FactTransaction would simply include the join to DimFingerprint as part of its definition. It would look something like this:

models/marts/fact_transaction.sql:

{{
    config(
        materialized='incremental',
        unique_key='transaction_key'
    )
}}

select
    -- columns from the source transaction table...
    t.transaction_key,
    t.amount,
    -- We join to the dimension and get the correct key during the build
    coalesce(df.sf_restaurant_key, 1) as sf_restaurant_key
from {{ ref('stg_transactions') }} as t
left join {{ ref('dim_fingerprint') }} as df on t.fingerprint_id = df.fingerprint_id

-- Incremental logic 
{% if is_incremental() %}
where t.transaction_date > (select max(transaction_date) from {{ this }})
{% endif %}

Benefit: This is a very advanced point. The previous shows the difference between the old ETL/Update-in-place world and the modern ELT/Rebuild-downstream-models world. 
Besides the migration the code, we're improving the entire data modelling paradigm.


By migrating this single stored procedure into a dbt DAG of models, we achieved several key benefits:

1. *Modularity & Readability*: The logic is no longer in one 500-line 'black box'. It's in a series of small, dependent, easy-to-understand SQL files.
2. *Testability*: I can now add unique and not_null tests to dim_salesforce_restaurant to guarantee data integrity automatically.
3. *Idempotency*: The incremental models ensure that re-running the job doesn't create duplicates or errors and is much more efficient.
4. *Transparency*: The automatically generated documentation and lineage graph in dbt make it easy for anyone on the team to understand how our key 
dimensions are built, from the raw source to the final analytical model.
