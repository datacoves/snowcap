from datetime import date, datetime, timezone

import pytest
import yaml

from snowcap import resources as res
from snowcap.enums import GrantType, ResourceType
from snowcap.privs import GrantedPrivilege, all_privs_for_resource_type
from snowcap.identifiers import URN, parse_URN
from snowcap.resource_name import ResourceName
from snowcap.resources.grant import _Grant, _RoleGrant, normalize_grant_expiration
from snowcap.resources.resource import ResourcePointer
from snowcap.var import VarString


def test_grant_global_priv():
    grant = res.Grant(priv="CREATE WAREHOUSE", on="ACCOUNT", to="somerole")
    assert grant.priv == "CREATE WAREHOUSE"
    assert grant.on == "ACCOUNT"
    assert grant.to.name == "somerole"
    assert (
        str(URN.from_resource(grant))
        == "urn:::grant/GRANT?grant_type=OBJECT&priv=CREATE WAREHOUSE&on=account/ACCOUNT&to=role/SOMEROLE"
    )
    assert grant.create_sql() == "GRANT CREATE WAREHOUSE ON ACCOUNT TO ROLE SOMEROLE"


def test_grant_account_obj_priv():
    """Test grant creation with resource object AND kwarg patterns."""
    expected_urn = "urn:::grant/GRANT?grant_type=OBJECT&priv=MODIFY&on=warehouse/SOMEWH&to=role/SOMEROLE"

    # Pattern 1: With resource object
    wh = res.Warehouse(name="somewh")
    grant_with_resource = res.Grant(priv="MODIFY", on=wh, to="somerole")
    assert grant_with_resource.priv == "MODIFY"
    assert grant_with_resource.on == "SOMEWH"
    assert grant_with_resource.on_type == ResourceType.WAREHOUSE
    assert grant_with_resource.to.name == "SOMEROLE"
    assert str(URN.from_resource(grant_with_resource)) == expected_urn

    # Pattern 2: With kwarg
    grant_with_kwarg = res.Grant(priv="MODIFY", on_warehouse="somewh", to="somerole")
    assert grant_with_kwarg.priv == "MODIFY"
    assert grant_with_kwarg.on == "SOMEWH"
    assert grant_with_kwarg.on_type == ResourceType.WAREHOUSE
    assert grant_with_kwarg.to.name == "SOMEROLE"
    assert str(URN.from_resource(grant_with_kwarg)) == expected_urn


def test_grant_schema_priv():
    """Test schema privilege grant creation with resource object AND kwarg patterns."""
    expected_urn = "urn:::grant/GRANT?grant_type=OBJECT&priv=CREATE VIEW&on=schema/SOMESCHEMA&to=role/SOMEROLE"

    # Pattern 1: With resource object
    sch = res.Schema(name="someschema")
    grant_with_resource = res.Grant(priv="CREATE VIEW", on=sch, to="somerole")
    assert grant_with_resource.priv == "CREATE VIEW"
    assert grant_with_resource.on == "SOMESCHEMA"
    assert grant_with_resource.on_type == ResourceType.SCHEMA
    assert grant_with_resource.to.name == "SOMEROLE"
    assert str(URN.from_resource(grant_with_resource)) == expected_urn

    # Pattern 2: With kwarg
    grant_with_kwarg = res.Grant(priv="CREATE VIEW", on_schema="someschema", to="somerole")
    assert grant_with_kwarg.priv == "CREATE VIEW"
    assert grant_with_kwarg.on == "SOMESCHEMA"
    assert grant_with_kwarg.on_type == ResourceType.SCHEMA
    assert grant_with_kwarg.to.name == "SOMEROLE"
    assert str(URN.from_resource(grant_with_kwarg)) == expected_urn


def test_grant_all():
    grant = res.Grant(priv="ALL", on_warehouse="somewh", to="somerole")
    assert grant.priv == "ALL"
    assert grant.on == "SOMEWH"
    assert grant.on_type == ResourceType.WAREHOUSE
    assert grant.to.name == "SOMEROLE"
    assert grant._data._privs == all_privs_for_resource_type(ResourceType.WAREHOUSE)
    assert (
        str(URN.from_resource(grant))
        == "urn:::grant/GRANT?grant_type=OBJECT&priv=ALL&on=warehouse/SOMEWH&to=role/SOMEROLE"
    )


def test_role_grant_to_user():
    """Test role grant to user creation with kwarg AND resource object patterns."""
    expected_urn = "urn:::role_grant/SOMEROLE?user=SOMEUSER"

    # Pattern 1: With kwarg
    grant_with_kwarg = res.RoleGrant(role="somerole", to_user="someuser")
    assert grant_with_kwarg.role.name == "somerole"
    assert grant_with_kwarg._data.to_user is not None
    assert grant_with_kwarg.to.name == "someuser"
    assert str(URN.from_resource(grant_with_kwarg)) == expected_urn

    # Pattern 2: With resource object
    grant_with_resource = res.RoleGrant(role="somerole", to=res.User(name="someuser"))
    assert grant_with_resource.role.name == "somerole"
    assert grant_with_resource._data.to_user is not None
    assert grant_with_resource.to.name == "someuser"
    assert str(URN.from_resource(grant_with_resource)) == expected_urn


def test_role_grant_to_role():
    """Test role grant to role creation with kwarg AND resource object patterns."""
    expected_urn = "urn:::role_grant/SOMEROLE?role=SOMEOTHERROLE"

    # Pattern 1: With kwarg
    grant_with_kwarg = res.RoleGrant(role="somerole", to_role="someotherrole")
    assert grant_with_kwarg.role.name == "somerole"
    assert grant_with_kwarg._data.to_role is not None
    assert grant_with_kwarg.to.name == "someotherrole"
    assert str(URN.from_resource(grant_with_kwarg)) == expected_urn

    # Pattern 2: With resource object
    grant_with_resource = res.RoleGrant(role="somerole", to=res.Role(name="someotherrole"))
    assert grant_with_resource.role.name == "somerole"
    assert grant_with_resource._data.to_role is not None
    assert grant_with_resource.to.name == "someotherrole"
    assert str(URN.from_resource(grant_with_resource)) == expected_urn


def test_grant_redirect_to_all():
    with pytest.raises(ValueError):
        res.Grant(priv="CREATE VIEW", on_all_schemas_in_database="somedb", to="somerole")


def test_grant_priv_is_serialized_uppercase():
    grant = res.Grant(priv="usage", on_warehouse="somewh", to="somerole")
    assert grant.priv == "USAGE"


def test_grant_on_accepts_resource_name():
    wh = res.Warehouse(name="somewh")
    assert isinstance(wh.name, ResourceName)
    grant = res.Grant(priv="usage", on_warehouse=wh.name, to="somerole")
    assert grant.on == "SOMEWH"
    assert grant.on_type == ResourceType.WAREHOUSE


def test_grant_on_dynamic_tables():
    grant = res.Grant(
        priv="SELECT",
        on_dynamic_table="somedb.someschema.sometable",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMETABLE"
    assert grant._data.on_type == ResourceType.DYNAMIC_TABLE

    dynamic_table = ResourcePointer(name="sometable", resource_type=ResourceType.DYNAMIC_TABLE)
    grant = res.Grant(
        priv="SELECT",
        on=dynamic_table,
        to="somerole",
    )
    assert grant._data.on == "SOMETABLE"
    assert grant._data.on_type == ResourceType.DYNAMIC_TABLE


def test_grant_on_cortex_search_service():
    """USAGE/MONITOR on a CORTEX SEARCH SERVICE parses and renders correctly.

    Cortex Search is a schema-scoped service. Grants like
        GRANT USAGE ON CORTEX SEARCH SERVICE <db>.<schema>.<svc> TO ROLE r
    let consuming roles query the service via SNOWFLAKE.CORTEX.SEARCH_PREVIEW;
    MONITOR exposes get_ai_observability_events logs.
    """
    grant = res.Grant(
        priv="USAGE",
        on_cortex_search_service="somedb.someschema.someservice",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMESERVICE"
    assert grant._data.on_type == ResourceType.CORTEX_SEARCH_SERVICE
    assert "USAGE ON CORTEX SEARCH SERVICE" in grant.create_sql()

    monitor_grant = res.Grant(
        priv="MONITOR",
        on_cortex_search_service="somedb.someschema.someservice",
        to="somerole",
    )
    assert monitor_grant._data.on_type == ResourceType.CORTEX_SEARCH_SERVICE
    assert "MONITOR ON CORTEX SEARCH SERVICE" in monitor_grant.create_sql()


def test_grant_on_cortex_agent_server_resolves_to_mcp_server():
    """'CORTEX AGENT SERVER' is the grant-side spelling of an MCP server.

    Snowflake creates an MCP server when an account connects an MCP client.
    SHOW MCP SERVERS lists it, but SHOW GRANTS reports privileges on it with
    granted_on 'CORTEX_AGENT_SERVER', and the DDL grammar accepts only
    MCP SERVER -- GRANT ... ON CORTEX AGENT SERVER is a syntax error. Reading
    that remote state used to abort plan with "Expected Grant.on_type to be
    one of (...)".
    """
    assert ResourceType("CORTEX AGENT SERVER") is ResourceType.MCP_SERVER

    # fetch_remote_state builds the spec directly via resource_cls.spec(**data),
    # bypassing Grant.__init__ and its OWNERSHIP rejection. Snowflake reports
    # the server it creates for an MCP client as OWNERSHIP to ACCOUNTADMIN.
    remote_spec = _Grant(
        priv="OWNERSHIP",
        on="somedb.someschema.someserver",
        on_type="CORTEX_AGENT_SERVER".replace("_", " "),
        to="somerole",
    )
    assert remote_spec.on_type == ResourceType.MCP_SERVER

    # However it is spelled in config, it renders as the DDL Snowflake accepts
    grant = res.Grant(
        priv="USAGE",
        on_cortex_agent_server="somedb.someschema.someserver",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMESERVER"
    assert grant._data.on_type == ResourceType.MCP_SERVER
    assert "USAGE ON MCP SERVER" in grant.create_sql()


def test_grant_on_external_function():
    """A grant names an external function as FUNCTION <name>(<arg types>).

    GRANT ... ON EXTERNAL FUNCTION is a syntax error, and SHOW GRANTS reports the grant with
    granted_on FUNCTION. The grant still depends on the ExternalFunction, so a plan creates
    the function before the grant.
    """
    external_function = res.ExternalFunction(
        name="MY_FN",
        database="MY_DB",
        schema="MY_SCHEMA",
        args=[{"name": "x", "data_type": "VARCHAR"}],
        returns="VARIANT",
        api_integration="MY_API",
        as_="https://example.com/x",
    )
    grant = res.Grant(priv="USAGE", on=external_function, to="somerole")
    assert grant.create_sql() == "GRANT USAGE ON FUNCTION MY_DB.MY_SCHEMA.MY_FN(VARCHAR) TO ROLE SOMEROLE"

    pointer_grant = res.Grant(priv="USAGE", on=external_function.to_pointer(), to="somerole")
    assert pointer_grant.create_sql() == grant.create_sql()

    fetched = res.Grant(priv="USAGE", on_function="MY_DB.MY_SCHEMA.MY_FN(VARCHAR)", to="somerole")
    assert URN.from_resource(grant) == URN.from_resource(fetched)

    assert URN.from_resource(external_function) in {URN.from_resource(ref) for ref in grant.refs}


def test_grant_on_dbt_project():
    """USAGE/MONITOR on a DBT PROJECT parses and renders correctly.

    A dbt project object (dbt Projects on Snowflake) is schema-scoped. USAGE
    lets a role execute the project and list/retrieve its files; MONITOR
    exposes project details + run history in Snowsight:
        GRANT USAGE   ON DBT PROJECT <db>.<schema>.<proj> TO ROLE r
        GRANT MONITOR ON DBT PROJECT <db>.<schema>.<proj> TO ROLE observer
    """
    grant = res.Grant(
        priv="USAGE",
        on_dbt_project="somedb.someschema.someproject",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMEPROJECT"
    assert grant._data.on_type == ResourceType.DBT_PROJECT
    assert "USAGE ON DBT PROJECT" in grant.create_sql()

    monitor_grant = res.Grant(
        priv="MONITOR",
        on_dbt_project="somedb.someschema.someproject",
        to="observer",
    )
    assert monitor_grant._data.on_type == ResourceType.DBT_PROJECT
    assert "MONITOR ON DBT PROJECT" in monitor_grant.create_sql()


def test_grant_on_semantic_view():
    """SELECT/REFERENCES on a SEMANTIC VIEW parses and renders correctly.

    Semantic Views are schema-scoped objects. Grants like
        GRANT SELECT ON SEMANTIC VIEW <db>.<schema>.<sv> TO ROLE r
    let consuming roles query the semantic view; REFERENCES lets roles
    reference it from other objects.
    """
    grant = res.Grant(
        priv="SELECT",
        on_semantic_view="somedb.someschema.somesv",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMESV"
    assert grant._data.on_type == ResourceType.SEMANTIC_VIEW
    assert "SELECT ON SEMANTIC VIEW" in grant.create_sql()

    references_grant = res.Grant(
        priv="REFERENCES",
        on_semantic_view="somedb.someschema.somesv",
        to="somerole",
    )
    assert references_grant._data.on_type == ResourceType.SEMANTIC_VIEW
    assert "REFERENCES ON SEMANTIC VIEW" in references_grant.create_sql()


def test_grant_create_semantic_view_on_schema():
    """CREATE SEMANTIC VIEW is a schema privilege granted like other CREATE <object> privs."""
    grant = res.Grant(priv="CREATE SEMANTIC VIEW", on_schema="somedb.someschema", to="somerole")
    assert grant.on_type == ResourceType.SCHEMA
    assert "GRANT CREATE SEMANTIC VIEW ON SCHEMA" in grant.create_sql()


def test_grant_on_adaptive_warehouse():
    """Grants on an ADAPTIVE warehouse render identically to grants on a STANDARD warehouse."""
    wh = res.Warehouse(name="somewh", warehouse_type="ADAPTIVE", max_query_performance_level="LARGE")

    usage_grant = res.Grant(priv="usage", on=wh, to="somerole")
    assert usage_grant.create_sql() == "GRANT USAGE ON WAREHOUSE SOMEWH TO ROLE SOMEROLE"

    operate_grant = res.Grant(priv="operate", on=wh, to="somerole")
    assert operate_grant.create_sql() == "GRANT OPERATE ON WAREHOUSE SOMEWH TO ROLE SOMEROLE"

    monitor_grant = res.Grant(priv="monitor", on=wh, to="somerole")
    assert monitor_grant.create_sql() == "GRANT MONITOR ON WAREHOUSE SOMEWH TO ROLE SOMEROLE"


def test_grant_on_mcp_server():
    """USAGE on an MCP SERVER parses and renders correctly via the on_mcp_server kwarg."""
    grant = res.Grant(
        priv="USAGE",
        on_mcp_server="somedb.sch.server1",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SCH.SERVER1"
    assert grant._data.on_type == ResourceType.MCP_SERVER
    assert grant.create_sql() == "GRANT USAGE ON MCP SERVER SOMEDB.SCH.SERVER1 TO ROLE SOMEROLE"


def test_grant_on_mcp_server_string_form():
    """The multi-word 'mcp server <fqn>' string form resolves on_type to MCP_SERVER."""
    grant = res.Grant(
        priv="USAGE",
        on="mcp server somedb.sch.server1",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SCH.SERVER1"
    assert grant._data.on_type == ResourceType.MCP_SERVER


def test_grant_mcp_server_all_privs_expansion():
    """ALL on an MCP SERVER expands to exactly MODIFY and USAGE."""
    assert set(all_privs_for_resource_type(ResourceType.MCP_SERVER)) == {"MODIFY", "USAGE"}


def test_grant_mcp_server_invalid_priv_raises():
    """An invalid privilege (e.g. SELECT) for an MCP SERVER raises ValueError."""
    with pytest.raises(ValueError):
        GrantedPrivilege.from_grant(privilege="SELECT", granted_on="MCP SERVER", name="somedb.sch.server1")


def test_grant_on_streamlit():
    """USAGE on a STREAMLIT parses and renders correctly.

    Streamlit is a schema-scoped app object. Granting USAGE lets a viewer
    role open and run the app:
        GRANT USAGE ON STREAMLIT <db>.<schema>.<app> TO ROLE r
    OWNERSHIP is established at create/deploy time, not transferred via GRANT.
    """
    grant = res.Grant(
        priv="USAGE",
        on_streamlit="somedb.someschema.someapp",
        to="somerole",
    )
    assert grant._data.on == "SOMEDB.SOMESCHEMA.SOMEAPP"
    assert grant._data.on_type == ResourceType.STREAMLIT
    assert "USAGE ON STREAMLIT" in grant.create_sql()


def test_grant_on_compute_pool():
    """USAGE on a COMPUTE POOL parses and renders correctly.

    Compute pools are account-scoped, so grants target a bare name:
        GRANT USAGE ON COMPUTE POOL <pool> TO ROLE r
    """
    grant = res.Grant(
        priv="USAGE",
        on_compute_pool="MY_POOL",
        to="SOME_ROLE",
    )
    assert grant.on_type == ResourceType.COMPUTE_POOL
    assert grant.on == "MY_POOL"
    assert "GRANT USAGE ON COMPUTE POOL" in grant.create_sql()


def test_grant_on_image_repository():
    """READ on an IMAGE REPOSITORY parses and renders correctly.

    Image repositories are schema-scoped, so grants target a fully
    qualified name:
        GRANT READ ON IMAGE REPOSITORY <db>.<schema>.<repo> TO ROLE r
    """
    grant = res.Grant(
        priv="READ",
        on_image_repository="DB.SPCS.REPO",
        to="SOME_ROLE",
    )
    assert grant.on_type == ResourceType.IMAGE_REPOSITORY
    assert grant.on == "DB.SPCS.REPO"
    assert "GRANT READ ON IMAGE REPOSITORY DB.SPCS.REPO" in grant.create_sql()


def test_grant_on_service():
    """MONITOR on a SERVICE parses and renders correctly.

    Services are schema-scoped, so grants target a fully qualified name:
        GRANT MONITOR ON SERVICE <db>.<schema>.<svc> TO ROLE r
    """
    grant = res.Grant(
        priv="MONITOR",
        on_service="DB.SPCS.SVC",
        to="SOME_ROLE",
    )
    assert grant.on_type == ResourceType.SERVICE
    assert grant.on == "DB.SPCS.SVC"
    assert "GRANT MONITOR ON SERVICE DB.SPCS.SVC" in grant.create_sql()


def test_grant_database_role_to_database_role():
    database = res.Database(name="somedb")
    parent = res.DatabaseRole(name="parent", database=database)
    child = res.DatabaseRole(name="child", database=database)
    grant = res.DatabaseRoleGrant(database_role=child, to_database_role=parent)
    assert grant.database_role.name == "child"
    assert grant.to.name == "parent"


def test_grant_database_role_to_account_role():
    database = res.Database(name="somedb")
    parent = res.Role(name="parent")
    child = res.DatabaseRole(name="child", database=database)
    grant = res.DatabaseRoleGrant(database_role=child, to_role=parent)
    assert grant.database_role.name == "child"
    assert grant.to.name == "parent"


def test_grant_database_role_to_system_role():
    database = res.Database(name="somedb")
    child = res.DatabaseRole(name="child", database=database)
    grant = res.DatabaseRoleGrant(database_role=child, to_role="SYSADMIN")
    assert grant.database_role.name == "child"
    assert grant.to.name == "SYSADMIN"


# =============================================================================
# Grants TO database roles tests
# =============================================================================


def test_grant_to_database_role_string():
    """Test grant TO a database role using string notation."""
    grant = res.Grant(
        priv="SELECT",
        on_table="somedb.someschema.sometable",
        to="somedb.mydbrole",  # Database role inferred from dot notation
    )
    assert grant.to_type == ResourceType.DATABASE_ROLE
    assert grant.to.name == "MYDBROLE"
    assert "TO DATABASE ROLE SOMEDB.MYDBROLE" in grant.create_sql()


def test_grant_to_database_role_object():
    """Test grant TO a database role using DatabaseRole object."""
    db_role = res.DatabaseRole(name="mydbrole", database="somedb")
    grant = res.Grant(priv="SELECT", on_table="somedb.someschema.sometable", to=db_role)
    assert grant.to_type == ResourceType.DATABASE_ROLE
    assert grant.to.name == "MYDBROLE"
    assert "TO DATABASE ROLE SOMEDB.MYDBROLE" in grant.create_sql()


def test_future_grant_to_database_role():
    """Test future grant TO a database role."""
    grant = res.Grant(priv="SELECT", on="FUTURE TABLES IN SCHEMA somedb.someschema", to="somedb.mydbrole")
    assert grant.to_type == ResourceType.DATABASE_ROLE
    assert grant.grant_type == GrantType.FUTURE
    sql = grant.create_sql()
    assert "GRANT SELECT ON FUTURE TABLES IN SCHEMA SOMEDB.SOMESCHEMA TO DATABASE ROLE SOMEDB.MYDBROLE" == sql


def test_future_grant_to_database_role_object():
    """Test future grant TO a database role using DatabaseRole object."""
    db_role = res.DatabaseRole(name="mydbrole", database="somedb")
    grant = res.Grant(priv="CREATE VIEW", on=["FUTURE", "SCHEMAS", res.Database(name="somedb")], to=db_role)
    assert grant.to_type == ResourceType.DATABASE_ROLE
    assert grant.grant_type == GrantType.FUTURE
    sql = grant.create_sql()
    assert "GRANT CREATE VIEW ON FUTURE SCHEMAS IN DATABASE SOMEDB TO DATABASE ROLE SOMEDB.MYDBROLE" == sql


# =============================================================================
# Multi-privilege grant tests (US-011)
# =============================================================================


class TestMultiPrivilegeGrants:
    """Tests for grants with multiple privileges (balboa pattern)."""

    def test_multi_priv_creates_separate_grants(self):
        """Test: priv: [USAGE, MONITOR] creates separate grant per privilege."""
        grant = res.Grant(priv=["USAGE", "MONITOR"], on_warehouse="somewh", to="somerole")
        # First privilege is the main grant
        assert grant.priv == "USAGE"
        # rest_of_privs contains the remaining privileges
        assert grant.rest_of_privs == ["MONITOR"]
        # process_shortcuts creates the additional grants
        additional_grants = grant.process_shortcuts()
        assert len(additional_grants) == 1
        assert additional_grants[0].priv == "MONITOR"
        assert additional_grants[0].on == "SOMEWH"
        assert additional_grants[0].to.name == "SOMEROLE"

    def test_multi_priv_on_stage_creates_grants(self):
        """Test: priv: [READ, WRITE] on stage creates 2 grants."""
        grant = res.Grant(priv=["READ", "WRITE"], on_stage="somestage", to="somerole")
        assert grant.priv == "READ"
        assert grant.rest_of_privs == ["WRITE"]
        additional_grants = grant.process_shortcuts()
        assert len(additional_grants) == 1
        assert additional_grants[0].priv == "WRITE"
        assert additional_grants[0].on_type == ResourceType.STAGE

    def test_each_grant_has_correct_privilege(self):
        """Test: Each grant has correct privilege after expansion."""
        grant = res.Grant(priv=["SELECT", "INSERT", "UPDATE"], on_table="sometable", to="somerole")
        assert grant.priv == "SELECT"
        additional_grants = grant.process_shortcuts()
        all_grants = [grant] + additional_grants
        privs = [g.priv for g in all_grants]
        assert privs == ["SELECT", "INSERT", "UPDATE"]
        # All grants target the same table
        for g in all_grants:
            assert g.on == "SOMETABLE"
            assert g.on_type == ResourceType.TABLE

    def test_grant_list_serialization(self):
        """Test: Grant list serialization works correctly."""
        grant = res.Grant(priv=["USAGE", "MONITOR", "OPERATE"], on_warehouse="somewh", to="somerole")
        additional_grants = grant.process_shortcuts()
        all_grants = [grant] + additional_grants
        assert len(all_grants) == 3
        # Verify all grants can generate SQL
        for g in all_grants:
            sql = g.create_sql()
            assert "GRANT" in sql
            assert "SOMEWH" in sql
            assert "SOMEROLE" in sql

    def test_multi_priv_preserves_grant_option(self):
        """Test: Grant option is preserved across all expanded grants."""
        grant = res.Grant(priv=["USAGE", "MONITOR"], on_warehouse="somewh", to="somerole", grant_option=True)
        additional_grants = grant.process_shortcuts()
        all_grants = [grant] + additional_grants
        for g in all_grants:
            assert g._data.grant_option is True

    def test_multi_priv_empty_list_raises_error(self):
        """Test: Empty privilege list raises error."""
        with pytest.raises(ValueError, match="at least one privilege"):
            res.Grant(priv=[], on_warehouse="somewh", to="somerole")

    def test_all_priv_expands_on_compute_pool(self):
        """Test: priv: ALL on a compute pool expands to the full non-ALL/non-OWNERSHIP list."""
        grant = res.Grant(priv="ALL", on_compute_pool="MY_POOL", to="R")
        assert grant._data._privs == ["MODIFY", "MONITOR", "OPERATE", "USAGE"]

    def test_all_priv_expands_on_image_repository(self):
        """Test: priv: ALL on an image repository expands to the full non-ALL/non-OWNERSHIP list."""
        grant = res.Grant(priv="ALL", on_image_repository="D.S.REPO", to="R")
        assert grant._data._privs == ["READ", "WRITE"]

    def test_all_priv_expands_on_service(self):
        """Test: priv: ALL on a service expands to the full non-ALL/non-OWNERSHIP list."""
        grant = res.Grant(priv="ALL", on_service="D.S.SVC", to="R")
        assert grant._data._privs == ["MONITOR", "OPERATE"]

    def test_single_priv_in_list_works(self):
        """Test: Single privilege in list works correctly."""
        grant = res.Grant(priv=["USAGE"], on_warehouse="somewh", to="somerole")
        assert grant.priv == "USAGE"
        assert grant.rest_of_privs == []
        additional_grants = grant.process_shortcuts()
        assert len(additional_grants) == 0

    def test_multi_priv_with_resource_object(self):
        """Test: Multi-privilege grant works with resource object."""
        wh = res.Warehouse(name="somewh")
        grant = res.Grant(priv=["USAGE", "MONITOR"], on=wh, to="somerole")
        assert grant.priv == "USAGE"
        additional_grants = grant.process_shortcuts()
        assert len(additional_grants) == 1
        assert additional_grants[0].priv == "MONITOR"
        assert additional_grants[0].on_type == ResourceType.WAREHOUSE

    def test_multi_priv_on_schema(self):
        """Test: Multi-privilege grant on schema."""
        grant = res.Grant(priv=["CREATE TABLE", "CREATE VIEW"], on_schema="someschema", to="somerole")
        assert grant.priv == "CREATE TABLE"
        additional_grants = grant.process_shortcuts()
        assert len(additional_grants) == 1
        assert additional_grants[0].priv == "CREATE VIEW"
        assert additional_grants[0].on_type == ResourceType.SCHEMA

    def test_multi_priv_from_config_dict(self):
        """Test: Multi-privilege from config dict (as in YAML)."""
        # Simulates what would come from YAML parsing
        config = {
            "priv": ["USAGE", "MONITOR"],
            "on_warehouse": "somewh",
            "to": "somerole",
        }
        grant = res.Grant(**config)
        all_grants = [grant] + grant.process_shortcuts()
        assert len(all_grants) == 2
        assert all_grants[0].priv == "USAGE"
        assert all_grants[1].priv == "MONITOR"


# =============================================================================
# Role grants with roles list tests (US-012)
# =============================================================================


class TestRoleGrantsWithRolesList:
    """Tests for role_grants with roles list (balboa pattern).

    The role_grants section in YAML supports multiple patterns:
    - role: X + to_role: Y (single role to single role)
    - role: X + to_user: Y (single role to single user)
    - role: X + to_roles: [Y, Z] (single role to multiple roles)
    - role: X + to_users: [Y, Z] (single role to multiple users)
    - roles: [X, Y] + to_role: Z (multiple roles to single role)
    - roles: [X, Y] + to_user: Z (multiple roles to single user)
    """

    def test_role_grants_single_role_to_single_role(self):
        """Test: role_grants: with role: X, to_role: Y creates one grant."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"role": "ANALYST", "to_role": "SYSADMIN"}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 1
        grant = blueprint_config.resources[0]
        assert grant.role.name == "ANALYST"
        assert grant.to.name == "SYSADMIN"

    def test_role_grants_single_role_to_single_user(self):
        """Test: role_grants: with role: X, to_user: Y creates one grant."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"role": "ANALYST", "to_user": "john_doe"}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 1
        grant = blueprint_config.resources[0]
        assert grant.role.name == "ANALYST"
        assert grant.to.name == "john_doe"

    def test_role_grants_roles_list_to_single_role(self):
        """Test: role_grants: with roles: [X, Y, Z] to_role: creates multiple grants."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"roles": ["ANALYST", "ENGINEER", "DATA_SCIENTIST"], "to_role": "SYSADMIN"}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 3

        # Verify all grants are to the same target role
        role_names = [grant.role.name for grant in blueprint_config.resources]
        assert "ANALYST" in role_names
        assert "ENGINEER" in role_names
        assert "DATA_SCIENTIST" in role_names

        for grant in blueprint_config.resources:
            assert grant.to.name == "SYSADMIN"

    def test_role_grants_roles_list_to_single_user(self):
        """Test: role_grants: with roles: [X, Y, Z] to_user: creates multiple grants."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"roles": ["ANALYST", "ENGINEER"], "to_user": "jane_doe"}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 2

        # Verify all grants are to the same target user
        role_names = [grant.role.name for grant in blueprint_config.resources]
        assert "ANALYST" in role_names
        assert "ENGINEER" in role_names

        for grant in blueprint_config.resources:
            assert grant.to.name == "jane_doe"

    def test_role_grants_single_role_to_roles_list(self):
        """Test: role_grants: with role: X, to_roles: [Y, Z] creates multiple grants."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"role": "ANALYST", "to_roles": ["SYSADMIN", "ACCOUNTADMIN", "SECURITYADMIN"]}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 3

        # Verify all grants are from the same source role
        for grant in blueprint_config.resources:
            assert grant.role.name == "ANALYST"

        # Verify different target roles
        to_role_names = [grant.to.name for grant in blueprint_config.resources]
        assert "SYSADMIN" in to_role_names
        assert "ACCOUNTADMIN" in to_role_names
        assert "SECURITYADMIN" in to_role_names

    def test_role_grants_single_role_to_users_list(self):
        """Test: role_grants: with role: X, to_users: [Y, Z] creates multiple grants."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"role": "ANALYST", "to_users": ["john_doe", "jane_doe", "bob_smith"]}]}
        blueprint_config = collect_blueprint_config(config)
        assert len(blueprint_config.resources) == 3

        # Verify all grants are from the same source role
        for grant in blueprint_config.resources:
            assert grant.role.name == "ANALYST"

        # Verify different target users
        to_user_names = [grant.to.name for grant in blueprint_config.resources]
        assert "john_doe" in to_user_names
        assert "jane_doe" in to_user_names
        assert "bob_smith" in to_user_names

    def test_role_grants_nested_role_hierarchies(self):
        """Test: Nested role hierarchies resolve correctly with multiple role_grants entries."""
        from snowcap.gitops import collect_blueprint_config

        config = {
            "role_grants": [
                # Create hierarchy: DEV_ANALYST -> DEV_ADMIN -> SYSADMIN
                {"role": "DEV_ANALYST", "to_role": "DEV_ADMIN"},
                {"role": "DEV_ADMIN", "to_role": "SYSADMIN"},
                # Also grant DEV_ANALYST to users
                {"role": "DEV_ANALYST", "to_users": ["developer1", "developer2"]},
            ]
        }
        blueprint_config = collect_blueprint_config(config)
        # 2 role-to-role grants + 2 role-to-user grants = 4 total
        assert len(blueprint_config.resources) == 4

        # Verify the hierarchy grants exist
        role_to_role_grants = [g for g in blueprint_config.resources if g._data.to_role is not None]
        role_to_user_grants = [g for g in blueprint_config.resources if g._data.to_user is not None]

        assert len(role_to_role_grants) == 2
        assert len(role_to_user_grants) == 2

    def test_role_grants_empty_roles_list_raises_error(self):
        """Test: Empty roles list raises error."""
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"roles": [], "to_role": "SYSADMIN"}]}
        with pytest.raises(ValueError, match="No role grants found"):
            collect_blueprint_config(config)

    def test_role_grants_mixed_patterns_in_same_config(self):
        """Test: Multiple role_grants entries with different patterns work together."""
        from snowcap.gitops import collect_blueprint_config

        config = {
            "role_grants": [
                # Pattern 1: single role to single role
                {"role": "DEV", "to_role": "SYSADMIN"},
                # Pattern 2: multiple roles to single role
                {"roles": ["ANALYST", "ENGINEER"], "to_role": "ACCOUNTADMIN"},
                # Pattern 3: single role to multiple users
                {"role": "READER", "to_users": ["user1", "user2"]},
            ]
        }
        blueprint_config = collect_blueprint_config(config)
        # 1 + 2 + 2 = 5 grants total
        assert len(blueprint_config.resources) == 5


class TestGrantOnList:
    """Tests for `on:` list expansion (multiple grants from one entry)."""

    def test_on_list_of_plain_objects_expands_to_multiple_grants(self):
        """Test: on: [warehouse FOO, warehouse BAR] expands to 2 grants."""
        grant = res.Grant(
            priv="USAGE",
            on=["warehouse FOO", "warehouse BAR"],
            to="somerole",
        )
        assert grant.priv == "USAGE"
        assert grant.on == "FOO"
        assert grant.on_type == ResourceType.WAREHOUSE
        assert grant.rest_of_ons == ["warehouse BAR"]
        additional = grant.process_shortcuts()
        assert len(additional) == 1
        assert additional[0].on == "BAR"
        assert additional[0].on_type == ResourceType.WAREHOUSE

    def test_on_list_of_mixed_resource_types(self):
        """Test: on: [warehouse FOO, database BAR] expands to 2 grants of different types."""
        grant = res.Grant(
            priv="USAGE",
            on=["warehouse FOO", "database BAR"],
            to="somerole",
        )
        assert grant.on == "FOO"
        assert grant.on_type == ResourceType.WAREHOUSE
        additional = grant.process_shortcuts()
        assert len(additional) == 1
        assert additional[0].on == "BAR"
        assert additional[0].on_type == ResourceType.DATABASE

    def test_on_list_of_multiword_types(self):
        """Test: on: list of multi-word resource types (git repository) expands."""
        grant = res.Grant(
            priv="READ",
            on=["git repository D.S.A", "git repository D.S.B"],
            to="somerole",
        )
        assert grant.on_type == ResourceType.GIT_REPOSITORY
        additional = grant.process_shortcuts()
        assert len(additional) == 1
        assert additional[0].on_type == ResourceType.GIT_REPOSITORY
        assert additional[0].on == "D.S.B"

    def test_on_list_4_element_grant_type_form_unchanged(self):
        """Test: existing on: [FUTURE/ALL, items, object_type, object] form still
        parses as a single grant (not expanded into multiple)."""
        grant = res.Grant(
            priv="SELECT",
            on=["FUTURE", "TABLES", "SCHEMA", "D.S"],
            to="somerole",
        )
        assert grant.rest_of_ons == []
        assert grant.on == "D.S"
        assert grant.on_type == ResourceType.SCHEMA

    def test_on_list_of_all_future_grants_still_expands(self):
        """Test: on: [all schemas in DB X, future schemas in DB X] still expands
        (existing behavior preserved)."""
        grant = res.Grant(
            priv="USAGE",
            on=["all schemas in database raw_prd", "future schemas in database raw_prd"],
            to="somerole",
        )
        assert grant.rest_of_ons == ["future schemas in database raw_prd"]
        additional = grant.process_shortcuts()
        assert len(additional) == 1


class TestSemanticViewBulkGrants:
    """ALL/FUTURE SEMANTIC VIEWS IN SCHEMA grants (string and list `on:` forms).

    SEMANTIC VIEW is the first multi-word plural resource type to exercise the
    generic ALL/FUTURE parser (grant.py's singularize path) end-to-end; prior
    coverage of that path stopped at single-word plurals like TABLES/SCHEMAS.
    """

    def test_all_semantic_views_in_schema_string_form(self):
        grant = res.Grant(
            priv="SELECT",
            on="ALL SEMANTIC VIEWS IN SCHEMA somedb.someschema",
            to="somerole",
        )
        assert grant.items_type == ResourceType.SEMANTIC_VIEW
        assert grant.on_type == ResourceType.SCHEMA
        assert grant.grant_type == GrantType.ALL
        assert "ON ALL SEMANTIC VIEW" in grant.create_sql()
        assert "IN SCHEMA SOMEDB.SOMESCHEMA" in grant.create_sql()

    def test_future_semantic_views_in_schema_list_form(self):
        grant = res.Grant(
            priv="SELECT",
            on=["FUTURE", "SEMANTIC VIEWS", "SCHEMA", "somedb.someschema"],
            to="somerole",
        )
        assert grant.items_type == ResourceType.SEMANTIC_VIEW
        assert grant.on_type == ResourceType.SCHEMA
        assert grant.grant_type == GrantType.FUTURE
        assert "ON FUTURE SEMANTIC VIEWS IN SCHEMA SOMEDB.SOMESCHEMA" in grant.create_sql()

    def test_on_all_semantic_views_in_schema_kwarg_raises(self):
        """on_all_* kwargs are rejected by design; only on=[...]/on="..." forms are supported."""
        with pytest.raises(ValueError):
            res.Grant(priv="SELECT", on_all_semantic_views_in_schema="somedb.someschema", to="somerole")


class TestInheritedGrants:
    """
    Tests for inherited grants: one container-level grant covering every current and future
    object of a type, in place of an ALL + FUTURE pair.

    https://docs.snowflake.com/en/user-guide/inherited-grants-intro
    """

    def test_string_form_on_a_schema(self):
        grant = res.Grant(priv="SELECT", on="INHERITED TABLES IN SCHEMA somedb.someschema", to="somerole")

        assert grant.grant_type == GrantType.INHERITED
        assert grant.items_type == ResourceType.TABLE
        assert grant.on_type == ResourceType.SCHEMA
        assert grant.on == "SOMEDB.SOMESCHEMA"
        assert grant.create_sql() == (
            "GRANT INHERITED SELECT ON ALL TABLES IN SCHEMA SOMEDB.SOMESCHEMA TO ROLE SOMEROLE"
        )
        assert grant.drop_sql() == (
            "REVOKE INHERITED SELECT ON ALL TABLES IN SCHEMA SOMEDB.SOMESCHEMA FROM ROLE SOMEROLE"
        )

    def test_multi_word_object_type_on_a_database(self):
        grant = res.Grant(priv="SELECT", on="INHERITED DYNAMIC TABLES IN DATABASE somedb", to="somerole")

        assert grant.items_type == ResourceType.DYNAMIC_TABLE
        assert grant.on_type == ResourceType.DATABASE
        assert "ON ALL DYNAMIC TABLES IN DATABASE SOMEDB" in grant.create_sql()

    def test_list_form(self):
        grant = res.Grant(priv="USAGE", on=["INHERITED", "SCHEMAS", "DATABASE", "somedb"], to="somerole")

        assert grant.grant_type == GrantType.INHERITED
        assert grant.items_type == ResourceType.SCHEMA
        assert "GRANT INHERITED USAGE ON ALL SCHEMAS IN DATABASE SOMEDB" in grant.create_sql()

    def test_resource_form(self):
        grant = res.Grant(priv="SELECT", on=["INHERITED", "TABLES", res.Database(name="somedb")], to="somerole")

        assert grant.on_type == ResourceType.DATABASE
        assert grant.on == "SOMEDB"

    def test_account_container(self):
        """Only inherited grants can be scoped to the whole account, and the account has no
        name of its own to render."""
        grant = res.Grant(priv="SELECT", on="INHERITED TABLES IN ACCOUNT", to="trust_center")

        assert grant.on_type == ResourceType.ACCOUNT
        assert grant.on == "ACCOUNT"
        assert grant.create_sql() == "GRANT INHERITED SELECT ON ALL TABLES IN ACCOUNT TO ROLE TRUST_CENTER"
        assert grant.drop_sql() == "REVOKE INHERITED SELECT ON ALL TABLES IN ACCOUNT FROM ROLE TRUST_CENTER"

    def test_all_and_future_cannot_target_the_whole_account(self):
        """Only inherited grants may be scoped to ACCOUNT. ALL/FUTURE + ACCOUNT must fail at
        construction, not render doubled-ACCOUNT SQL that only errors mid-apply."""
        for keyword in ("ALL", "FUTURE"):
            with pytest.raises(ValueError, match="cannot target the whole account"):
                res.Grant(priv="SELECT", on=f"{keyword} TABLES IN ACCOUNT", to="somerole")

    def test_a_database_named_account_is_not_the_account_container(self):
        grant = res.Grant(priv="SELECT", on="INHERITED TABLES IN DATABASE account", to="somerole")

        assert grant.on_type == ResourceType.DATABASE
        assert grant.on == "ACCOUNT"
        assert "IN DATABASE ACCOUNT" in grant.create_sql()

    def test_inherited_flag_upgrades_a_grant_on_all(self):
        grant = res.Grant(priv="SELECT", on="ALL TABLES IN DATABASE somedb", inherited=True, to="somerole")

        assert grant.grant_type == GrantType.INHERITED
        assert "GRANT INHERITED SELECT ON ALL TABLES IN DATABASE SOMEDB" in grant.create_sql()

    def test_inherited_flag_rejects_object_grants(self):
        with pytest.raises(ValueError, match="inherited=True applies to grants on all objects"):
            res.Grant(priv="SELECT", on_table="somedb.someschema.sometable", inherited=True, to="somerole")

    def test_inherited_flag_rejects_future_grants(self):
        with pytest.raises(ValueError, match="inherited=True applies to grants on all objects"):
            res.Grant(priv="SELECT", on="FUTURE TABLES IN DATABASE somedb", inherited=True, to="somerole")

    def test_database_role_grantee(self):
        grant = res.Grant(
            priv="SELECT",
            on="INHERITED TABLES IN SCHEMA somedb.someschema",
            to=res.DatabaseRole(name="somerole", database="somedb"),
        )

        assert "TO DATABASE ROLE SOMEDB.SOMEROLE" in grant.create_sql()

    def test_multiple_privs_expand_to_one_grant_each(self):
        grant = res.Grant(priv=["SELECT", "INSERT"], on="INHERITED TABLES IN DATABASE somedb", to="somerole")
        extra = grant.process_shortcuts()

        assert len(extra) == 1
        assert {grant.priv, extra[0].priv} == {"SELECT", "INSERT"}
        assert extra[0].grant_type == GrantType.INHERITED

    def test_urn_is_distinct_from_the_equivalent_all_grant(self):
        """An inherited grant and an ON ALL grant on the same target are different objects
        in Snowflake and must not collide in the plan."""
        inherited = res.Grant(priv="SELECT", on="INHERITED TABLES IN DATABASE somedb", to="somerole")
        on_all = res.Grant(priv="SELECT", on="ALL TABLES IN DATABASE somedb", to="somerole")

        assert inherited.fqn != on_all.fqn
        assert inherited.fqn.params["grant_type"] == "INHERITED"
        assert on_all.fqn.params["grant_type"] == "ALL"

    def test_grant_option_is_rejected(self):
        with pytest.raises(ValueError, match="WITH GRANT OPTION"):
            res.Grant(
                priv="SELECT",
                on="INHERITED TABLES IN DATABASE somedb",
                to="somerole",
                grant_option=True,
            )

    def test_priv_all_is_rejected(self):
        with pytest.raises(ValueError, match="require explicit privileges"):
            res.Grant(priv="ALL", on="INHERITED TABLES IN DATABASE somedb", to="somerole")

    def test_unsupported_object_types_are_rejected(self):
        with pytest.raises(ValueError, match="cannot be the target of an inherited grant"):
            res.Grant(priv="USAGE", on="INHERITED SHARES IN ACCOUNT", to="somerole")

    def test_usage_on_roles_is_rejected(self):
        with pytest.raises(ValueError, match="USAGE on ROLE cannot be granted"):
            res.Grant(priv="USAGE", on="INHERITED ROLES IN ACCOUNT", to="somerole")

    def test_export_round_trips(self):
        from snowcap.resources.grant import grant_yaml

        for on in [
            "INHERITED TABLES IN SCHEMA somedb.someschema",
            "INHERITED DYNAMIC TABLES IN DATABASE somedb",
            "INHERITED TABLES IN ACCOUNT",
        ]:
            grant = res.Grant(priv="SELECT", on=on, to="somerole")
            exported = grant_yaml(grant.to_dict())
            reimported = res.Grant(**exported)

            assert reimported.fqn == grant.fqn, on
            assert reimported.create_sql() == grant.create_sql(), on

    def test_from_sql_round_trips_each_container(self):
        for sql in [
            "GRANT INHERITED SELECT ON ALL TABLES IN SCHEMA somedb.someschema TO ROLE somerole",
            "GRANT INHERITED USAGE ON ALL SCHEMAS IN DATABASE somedb TO ROLE somerole",
            "GRANT INHERITED SELECT ON ALL TABLES IN ACCOUNT TO ROLE somerole",
        ]:
            grant = res.Grant.from_sql(sql)

            assert grant.grant_type == GrantType.INHERITED, sql
            assert grant.create_sql() == sql.upper(), sql

    def test_string_form_accepts_a_three_word_collection_type(self):
        """A 3-word object type in the plural (CORTEX SEARCH SERVICES) must parse in the string
        form, not split into tokens and trip the item-count guard."""
        grant = res.Grant(priv="USAGE", on="INHERITED CORTEX SEARCH SERVICES IN SCHEMA db.s", to="r")

        assert grant.items_type == ResourceType.CORTEX_SEARCH_SERVICE
        assert grant.on_type == ResourceType.SCHEMA
        assert "ON ALL CORTEX SEARCH SERVICES IN SCHEMA DB.S" in grant.create_sql()

    def test_from_sql_leaves_grants_on_all_alone(self):
        grant = res.Grant.from_sql("GRANT SELECT ON ALL TABLES IN SCHEMA somedb.someschema TO ROLE somerole")

        assert grant.grant_type == GrantType.ALL

    def test_yaml_config_accepts_the_inherited_key(self):
        from snowcap.gitops import collect_blueprint_config

        config = {
            "grants": [
                {"priv": "SELECT", "on": "INHERITED TABLES IN DATABASE somedb", "to": "somerole"},
                {"priv": "SELECT", "on": "ALL TABLES IN DATABASE otherdb", "inherited": True, "to": "somerole"},
            ]
        }

        blueprint_config = collect_blueprint_config(config)
        grants = [r for r in blueprint_config.resources if isinstance(r, res.Grant)]

        assert len(grants) == 2
        assert all(g.grant_type == GrantType.INHERITED for g in grants)


class TestRoleGrantExpiration:
    """Temporary role grants to users (GRANT ROLE ... FOR INTERVAL / UNTIL)."""

    def test_for_interval(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="24 hours")
        assert grant._data.for_interval == "24 HOURS"
        assert grant.to_dict()["has_expiration"] is True
        # The expiration is not part of the grant's identity.
        assert str(URN.from_resource(grant)) == "urn:::role_grant/ONCALL?user=ALICE"

    def test_until_is_normalized(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", until="2026-12-01 10:00:00+00:00")
        assert grant._data.until == "2026-12-01T10:00:00Z"
        assert grant.to_dict()["has_expiration"] is True

    def test_until_converts_offsets_to_utc(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", until="2026-12-01T10:00:00-07:00")
        assert grant._data.until == "2026-12-01T17:00:00Z"

    def test_permanent_grant_has_no_expiration(self):
        grant = res.RoleGrant(role="somerole", to_user="someuser")
        assert grant.to_dict()["has_expiration"] is False
        assert grant._data.for_interval is None
        assert grant._data.until is None

    def test_for_interval_and_until_are_mutually_exclusive(self):
        with pytest.raises(ValueError, match="Only one of for_interval or until"):
            res.RoleGrant(role="oncall", to_user="alice", for_interval="1 HOUR", until="2026-01-01T00:00:00Z")

    def test_expiration_rejected_on_grant_to_role(self):
        with pytest.raises(ValueError, match="only be used on a grant of a role to a user"):
            res.RoleGrant(role="oncall", to_role="other_role", for_interval="1 HOUR")
        with pytest.raises(ValueError, match="only be used on a grant of a role to a user"):
            res.RoleGrant(role="oncall", to_role="other_role", until="2026-01-01T00:00:00Z")

    def test_for_interval_format_is_validated(self):
        for bad in ("1 DAY 12 HOURS", "0 HOURS", "abc", "-5 MINUTES"):
            with pytest.raises(ValueError, match="for_interval"):
                res.RoleGrant(role="oncall", to_user="alice", for_interval=bad)

    def test_for_interval_accepts_singular_units(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="1 DAY")
        assert grant._data.for_interval == "1 DAY"

    def test_until_requires_a_timezone(self):
        with pytest.raises(ValueError, match="timezone"):
            res.RoleGrant(role="oncall", to_user="alice", until="2026-01-01 10:00:00")

    def test_from_sql_for_interval(self):
        grant = res.RoleGrant.from_sql("GRANT ROLE oncall TO USER alice FOR INTERVAL '24 HOURS'")
        assert grant._data.for_interval == "24 HOURS"
        assert grant._data.to_user.name == "alice"

    def test_from_sql_until(self):
        grant = res.RoleGrant.from_sql("GRANT ROLE oncall TO USER alice UNTIL '2026-12-01T00:00:00Z'")
        assert grant._data.until == "2026-12-01T00:00:00Z"

    def test_from_sql_reset_expiration_is_tolerated(self):
        grant = res.RoleGrant.from_sql("GRANT ROLE oncall TO USER alice FOR INTERVAL '24 HOURS' RESET EXPIRATION")
        assert grant._data.for_interval == "24 HOURS"

    def test_yaml_config_passes_expiration_through(self):
        from snowcap.gitops import collect_blueprint_config

        config = {
            "role_grants": [
                {"role": "oncall", "to_user": "alice", "for_interval": "24 HOURS"},
                {"role": "oncall", "to_user": "bob", "until": "2026-12-01T00:00:00Z"},
            ]
        }
        blueprint_config = collect_blueprint_config(config)
        grants = [r for r in blueprint_config.resources if isinstance(r, res.RoleGrant)]
        assert grants[0]._data.for_interval == "24 HOURS"
        assert grants[1]._data.until == "2026-12-01T00:00:00Z"

    def test_yaml_config_rejects_expiration_on_grant_to_role(self):
        from snowcap.gitops import collect_blueprint_config

        config = {"role_grants": [{"role": "oncall", "to_role": "other_role", "for_interval": "1 HOUR"}]}
        with pytest.raises(ValueError, match="only be used on a grant of a role to a user"):
            collect_blueprint_config(config)

    def test_normalize_expiration_rejects_naive_datetime_without_connector_opt_in(self):
        naive = datetime(2026, 12, 1, 0, 0, 0)
        with pytest.raises(ValueError, match="timezone designator"):
            normalize_grant_expiration(naive)
        assert normalize_grant_expiration(naive, allow_naive_datetime=True) == "2026-12-01T00:00:00Z"

    def test_normalize_expiration_accepts_aware_datetime(self):
        aware = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
        assert normalize_grant_expiration(aware) == "2026-12-01T10:00:00Z"

    def test_yaml_unquoted_naive_until_is_rejected(self):
        config = yaml.safe_load("until: 2026-12-01 00:00:00")
        assert isinstance(config["until"], datetime)
        with pytest.raises(ValueError, match="timezone designator"):
            res.RoleGrant(role="oncall", to_user="alice", until=config["until"])

    def test_yaml_unquoted_aware_until_is_accepted_and_normalized(self):
        zulu = yaml.safe_load("until: 2026-12-01T00:00:00Z")["until"]
        offset = yaml.safe_load("until: 2026-12-01T00:00:00+02:00")["until"]

        assert res.RoleGrant(role="oncall", to_user="alice", until=zulu)._data.until == "2026-12-01T00:00:00Z"
        assert res.RoleGrant(role="oncall", to_user="alice", until=offset)._data.until == "2026-11-30T22:00:00Z"

    def test_to_dict_normalizes_a_datetime_resolved_from_a_var(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", until="{{ var.until }}")
        grant._data.until = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
        assert grant.to_dict()["until"] == "2026-12-01T10:00:00Z"

    def test_to_dict_rejects_a_naive_datetime_resolved_from_a_var(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", until="{{ var.until }}")
        grant._data.until = datetime(2026, 12, 1, 10, 0, 0)
        with pytest.raises(ValueError, match="timezone designator"):
            grant.to_dict()

    @pytest.mark.parametrize("bad_value", [date(2026, 12, 1), 12345])
    def test_to_dict_rejects_non_timestamp_until_resolved_from_a_var(self, bad_value):
        grant = res.RoleGrant(role="oncall", to_user="alice", until="{{ var.until }}")
        grant._data.until = bad_value
        with pytest.raises(ValueError, match="until must be a timestamp"):
            grant.to_dict()

    def test_templated_for_interval_is_normalized_after_resolution(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="{{ var.interval }}")
        assert isinstance(grant._data.for_interval, VarString)
        grant._data.for_interval = grant._data.for_interval.to_string({"interval": "24 hours"}, {})
        serialized = grant.to_dict()
        assert serialized["for_interval"] == "24 HOURS"
        assert serialized["has_expiration"] is True

    def test_templated_for_interval_invalid_after_resolution(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="{{ var.interval }}")
        grant._data.for_interval = grant._data.for_interval.to_string({"interval": "36"}, {})
        with pytest.raises(ValueError, match="for_interval"):
            grant.to_dict()

    def test_to_dict_rejects_non_string_for_interval_after_resolution(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="{{ var.interval }}")
        grant._data.for_interval = 36
        with pytest.raises(ValueError, match="for_interval"):
            grant.to_dict()

    def test_non_string_for_interval_is_rejected_at_construction(self):
        with pytest.raises(ValueError, match="for_interval"):
            res.RoleGrant(role="oncall", to_user="alice", for_interval=36)

    def test_has_expiration_cannot_be_passed_to_spec_init(self):
        with pytest.raises(TypeError, match="has_expiration"):
            _RoleGrant(role="oncall", to_user="alice", has_expiration=True)

    def test_role_grant_export_omits_null_until_and_preserves_temporary_until(self):
        from snowcap.operations.export import _format_resource_config

        urn = parse_URN("urn:::role_grant/ONCALL?user=ALICE")

        permanent = _format_resource_config(
            urn,
            {"role": "ONCALL", "to_user": "ALICE", "until": None},
            ResourceType.ROLE_GRANT,
        )
        assert permanent == {"role": "ONCALL", "to_user": "ALICE"}

        temporary = _format_resource_config(
            urn,
            {"role": "ONCALL", "to_user": "ALICE", "until": "2099-12-01T00:00:00Z"},
            ResourceType.ROLE_GRANT,
        )
        assert temporary == {"role": "ONCALL", "to_user": "ALICE", "until": "2099-12-01T00:00:00Z"}

    def test_to_dict_recomputes_has_expiration_after_resolution(self):
        grant = res.RoleGrant(role="oncall", to_user="alice", for_interval="{{ var.interval }}")
        grant._data.for_interval = grant._data.for_interval.to_string({"interval": "24 hours"}, {})
        assert grant.to_dict()["has_expiration"] is True
        grant._data.for_interval = None
        assert grant.to_dict()["has_expiration"] is False
        grant._data.until = "2026-12-01T00:00:00Z"
        assert grant.to_dict()["has_expiration"] is True
