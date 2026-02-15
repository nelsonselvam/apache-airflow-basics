# ============================================================================
# AIRFLOW 3.0 ASSETS - Learning Example
# ============================================================================
# This file demonstrates the new @asset decorator introduced in Airflow 3.0
# Assets represent data dependencies and enable data-aware scheduling
#
# Key Concepts:
# - @asset: Decorator that defines a data asset (replaces Dataset from 2.x)
# - schedule: When the asset should be produced (time-based or asset-based)
# - Asset dependencies: Assets can trigger other assets when they update
# - XCom: Cross-communication mechanism to pass data between tasks
# ============================================================================

from airflow.sdk import asset, Asset, Context

# ============================================================================
# ASSET 1: user (Root/Producer Asset)
# ============================================================================
# This is a ROOT asset - it doesn't depend on any other assets
# It runs on a time-based schedule (@daily) and produces user data
#
# @asset decorator parameters:
# - schedule: "@daily" means run once per day (time-based trigger)
# - uri: The data source location (can be accessed via self.uri)
#
# Function parameters:
# - self: Gives access to asset metadata (self.uri, self.name, etc.)
#
# Return value:
# - The data this asset produces (stored in XCom for downstream assets)
# ============================================================================
@asset(
    schedule = "@daily",              # Time-based: Run once per day
    uri = "https://randomuser.me/api/" # Data source URI
)
def user(self) -> dict:
    """
    Fetch user data from the Random User API.
    
    This asset is scheduled to run daily and fetches fresh user data.
    The returned data is automatically stored in XCom and can be
    consumed by downstream assets that depend on this one.
    """
    import requests
    r = requests.get(self.uri)  # Access URI from the @asset decorator
    return r.json()              # Return data (stored in XCom)

# ============================================================================
# ASSET 2: user_location (Dependent/Consumer Asset)
# ============================================================================
# This is a DEPENDENT asset - it runs when the 'user' asset updates
#
# @asset decorator parameters:
# - schedule: 'user' (not a string!) means run when 'user' asset updates
#   This creates a data dependency chain: user → user_location
#
# Function parameters:
# - user: Asset - The upstream asset this depends on (for metadata access)
# - context: Context - Airflow context with task instance, XCom, etc.
#
# XCom Pull:
# - Retrieves data produced by the upstream 'user' asset
# - dag_id: The DAG that produced the data (user.name)
# - task_ids: The task that produced the data (user.name)
# - include_prior_dates: Look back to previous runs if needed
# ============================================================================
@asset(
    schedule = user  # Asset-based: Run when 'user' asset updates
)
def user_location(user: Asset, context: Context) -> dict[str]:
    """
    Extract location data from the user asset.
    
    This asset is triggered automatically when the 'user' asset updates.
    It pulls the user data from XCom and extracts just the location info.
    """
    # Pull data from the upstream 'user' asset via XCom
    user_data = context['ti'].xcom_pull(
        dag_id=user.name,              # DAG name of the upstream asset
        task_ids=user.name,            # Task name of the upstream asset
        include_prior_dates=True,      # Look at previous runs if needed
    )
    # Extract and return just the location data
    return user_data['results'][0]['location']

# ============================================================================
# ASSET 3: user_login (Another Dependent/Consumer Asset)
# ============================================================================
# Similar to user_location, but extracts login information instead
# Both user_location and user_login run in parallel when 'user' updates
#
# Asset Dependency Graph:
#                    user (runs @daily)
#                      |
#         +------------+------------+
#         |                         |
#   user_location              user_login
#   (extracts location)        (extracts login)
# ============================================================================
@asset(
    schedule = user  # Asset-based: Run when 'user' asset updates
)
def user_login(user: Asset, context: Context) -> str:
    """
    Extract login data from the user asset.
    
    This asset runs in parallel with user_location when 'user' updates.
    Both assets pull the same user data but extract different fields.
    """
    # Pull data from the upstream 'user' asset via XCom
    user_data = context['ti'].xcom_pull(
        dag_id=user.name,              # DAG name of the upstream asset
        task_ids=user.name,            # Task name of the upstream asset
        include_prior_dates=True,      # Look at previous runs if needed
    )
    # Extract and return just the login data
    return user_data['results'][0]['login']


"""
@asset.multi - Produce Multiple Assets from a Single Function
==============================================================

This decorator allows ONE function to produce MULTIPLE assets at once.
Instead of creating separate functions for user_location and user_login,
we can fetch the data once and return both pieces.

Key differences from regular @asset:
1. Uses @asset.multi instead of @asset
2. Requires 'outlets' parameter - a list of Asset objects to produce
3. Returns a LIST (one item per outlet) instead of a single value
4. More efficient - fetches user data once, not twice

How it works:
- Schedule: Runs when the 'user' asset is updated
- Outlets: Declares it will produce 2 assets: "user_location" and "user_login"
- Return value: A list with 2 items [location_dict, login_dict]
  - First item (index 0) → user_location asset
  - Second item (index 1) → user_login asset

Benefits:
- Avoids duplicate API calls or XCom pulls
- Keeps related data processing together
- More efficient than running separate tasks
"""
# @asset.multi(
#     schedule = user,
#     outlets=[
#         Asset(name = "user_location"),
#         Asset(name = "user_login")
#     ]
# )
# def user_info(user:Asset, context: Context) -> list[dict[str]]:
#     user_data = context['ti'].xcom_pull(
#         dag_id=user.name,
#         task_ids=user.name,
#         include_prior_dates=True,
#         )
#     return [
#         user_data['results'][0]['location'],
#         user_data['results'][0]['login']
#     ]