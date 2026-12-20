import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Union

from inflection import pluralize, singularize

from ..enums import (
    NON_INHERITABLE_RESOURCE_TYPES,
    NON_INHERITABLE_USAGE_TARGETS,
    AccountEdition,
    GrantType,
    ParseableEnum,
    ResourceType,
    resource_type_is_integration,
)
from ..identifiers import (
    FQN,
    parse_FQN,
    resource_label_for_type,
    resource_type_for_label,
)
from ..parse import format_collection_string, parse_grant
from ..privs import all_privs_for_resource_type
from ..props import FlagProp, IdentifierProp, Props
from ..resource_name import ResourceName
from ..role_ref import RoleRef
from ..scope import AccountScope
from ..var import VarString, string_contains_var
from .resource import NamedResource, Resource, ResourcePointer, ResourceSpec
from .role import DatabaseRole, Role
from .user import User

logger = logging.getLogger("snowcap")


INHERITED_GRANT_DOCS = "https://docs.snowflake.com/en/user-guide/inherited-grants-intro"

# Keywords that introduce a grant on a collection of objects in a container, as opposed to
# a grant on one named object.
COLLECTION_GRANT_KEYWORDS = (GrantType.FUTURE, GrantType.ALL, GrantType.INHERITED)


def _is_account_container(on_items: list) -> bool:
    """
    True for `<keyword> <objects> IN ACCOUNT`, where the container is the account itself.

    A database or schema may legitimately be named ACCOUNT, so the trailing ACCOUNT only
    means the account container when it is not preceded by a container type keyword:
    ["INHERITED", "TABLES", "ACCOUNT"] is the account, while
    ["ALL", "TABLES", "DATABASE", "ACCOUNT"] is a database that happens to be called that.
    """
    last = on_items[-1]
    if not isinstance(last, str) or last.upper() != "ACCOUNT":
        return False
    if len(on_items) < 3:
        return False
    preceding = on_items[-2]
    return not (
        isinstance(preceding, str) and preceding.upper() in (ResourceType.DATABASE.value, ResourceType.SCHEMA.value)
    )


def _validate_inherited_grant(grant: "_Grant") -> None:
    """
    Reject inherited grants that Snowflake will not accept.

    These are checked here rather than left to Snowflake so the failure surfaces at plan
    time, against the line of config that caused it, instead of mid-apply. The list is not
    exhaustive: Snowflake also rejects privileges whose only target is the account, and
    inherited grants on shared databases, which Snowcap cannot always determine locally.
    """
    if grant.items_type is None:
        raise ValueError(
            "Inherited grants target a collection of objects in a container, "
            "e.g. on='INHERITED TABLES IN SCHEMA somedb.someschema'"
        )
    if grant.grant_option:
        raise ValueError(f"Inherited grants do not support WITH GRANT OPTION. See {INHERITED_GRANT_DOCS}")
    if grant.priv == "ALL":
        raise ValueError(
            "Inherited grants require explicit privileges; priv='ALL' is not supported. "
            "List the privileges you want, e.g. priv=['SELECT', 'INSERT']."
        )
    # Inherited grants never transfer ownership, so OWNERSHIP is not a valid inherited priv.
    if grant.priv == "OWNERSHIP":
        raise ValueError(f"{grant.priv} cannot be granted as an inherited grant. See {INHERITED_GRANT_DOCS}")
    if grant.items_type in NON_INHERITABLE_RESOURCE_TYPES:
        raise ValueError(
            f"{grant.items_type} objects cannot be the target of an inherited grant. See {INHERITED_GRANT_DOCS}"
        )
    if grant.priv == "USAGE" and grant.items_type in NON_INHERITABLE_USAGE_TARGETS:
        raise ValueError(
            f"USAGE on {grant.items_type} cannot be granted as an inherited grant. See {INHERITED_GRANT_DOCS}"
        )
    if grant.on_type not in (ResourceType.ACCOUNT, ResourceType.DATABASE, ResourceType.SCHEMA):
        raise ValueError(
            f"Inherited grants can only be created on ACCOUNT, DATABASE, or SCHEMA containers, "
            f"got {grant.on_type}. See {INHERITED_GRANT_DOCS}"
        )


@dataclass(unsafe_hash=True)
class _Grant(ResourceSpec):
    priv: str
    on: str
    on_type: ResourceType
    to: RoleRef
    items_type: ResourceType = None
    to_type: ResourceType = None
    grant_option: bool = False
    grant_type: GrantType = field(default=GrantType.OBJECT, metadata={"fetchable": False})
    owner: Role = field(default=None, metadata={"fetchable": False})
    _privs: list[str] = field(default_factory=list, metadata={"triggers_create": True})

    def __post_init__(self):
        super().__post_init__()

        self.on = str(parse_FQN(self.on))

        if isinstance(self.priv, str):
            self.priv = self.priv.upper()
        if self.on_type is None:
            raise ValueError("on_type must be set")
        if self.on_type == ResourceType.EXTERNAL_FUNCTION:
            # GRANT ... ON EXTERNAL FUNCTION is a syntax error, and SHOW GRANTS reports these
            # grants as granted_on FUNCTION. Grant.__init__ keeps its dependency pointer typed
            # EXTERNAL_FUNCTION, so the plan still orders the grant after the function.
            self.on_type = ResourceType.FUNCTION
        if "," in self.priv:
            raise ValueError("priv must be a single privilege, not a list")
        if not self._privs:
            if self.priv == "ALL":
                self._privs = sorted(all_privs_for_resource_type(self.on_type))
            else:
                self._privs = [self.priv]

        if self.to is None:
            raise ValueError(
                f"Grant 'to' field is None after coercion - priv={self.priv}, on={self.on}, on_type={self.on_type}"
            )
        self.to_type = self.to.resource_type

        if self.grant_type == GrantType.INHERITED:
            _validate_inherited_grant(self)


class Grant(Resource):
    """
    Description:
        Represents a grant of privileges on a resource to a role in Snowflake.

    Snowflake Docs:
        https://docs.snowflake.com/en/sql-reference/sql/grant-privilege

    Fields:
        priv (string, required): The privilege to grant. Examples include 'SELECT', 'INSERT', 'CREATE TABLE'.
        on (string or Resource, required): The resource on which the privilege is granted. Can be a string like 'ACCOUNT' or a specific resource object.
        to (string or Role, required): The role to which the privileges are granted.
        grant_option (bool): Specifies whether the grantee can grant the privileges to other roles. Defaults to False.
        owner (string or Role): The owner role of the grant. Defaults to 'SYSADMIN'. For inherited grants, names the role holding MANAGE GRANTS on the container.
        inherited (bool): Turns a grant on all objects in a container into an inherited grant, which also covers objects created later. Defaults to False.

    Python:

        ```python
        # Global Privs:
        grant = Grant(priv="CREATE WAREHOUSE", on="ACCOUNT", to="somerole")

        # Warehouse Privs:
        grant = Grant(priv="OPERATE", on=Warehouse(name="foo"), to="somerole")
        grant = Grant(priv="OPERATE", on_warehouse="foo", to="somerole")

        # Schema Privs:
        grant = Grant(priv="CREATE TABLE", on=Schema(name="foo"), to="somerole")
        grant = Grant(priv="CREATE TABLE", on_schema="foo", to="somerole")

        # Table Privs:
        grant = Grant(priv="SELECT", on_table="sometable", to="somerole")

        future_grant = Grant(
            priv="CREATE TABLE",
            on=["FUTURE", "SCHEMAS", Database(name="somedb")],
            to="somerole",
        )
        future_grant = Grant(
            priv="CREATE TABLE",
            on=["FUTURE", "SCHEMAS", "DATABASE", "somedb"],
            to="somerole",
        )

        # Schema Object Privs:
        grant_on_all = Grant(
            priv=["SELECT", "INSERT"],
            on=["ALL", "TABLES", Schema(name="someschema")],
            to="somerole",
        )
        grant_on_all = Grant(
            priv="READ",
            on=["ALL", "IMAGE REPOSITORIES", "SCHEMA", "someschema"],
            to="somerole",
        )

        # Inherited Grants (covers current and future objects with one grant):
        inherited_grant = Grant(
            priv="SELECT",
            on="INHERITED TABLES IN SCHEMA somedb.someschema",
            to="somerole",
        )
        inherited_grant = Grant(
            priv="SELECT",
            on=["INHERITED", "TABLES", Database(name="somedb")],
            to="somerole",
        )
        # The account can only be the container of an inherited grant
        inherited_grant = Grant(priv="SELECT", on="INHERITED TABLES IN ACCOUNT", to="somerole")
        # Or upgrade an existing grant on all objects in place
        inherited_grant = Grant(
            priv="SELECT",
            on="ALL TABLES IN DATABASE somedb",
            inherited=True,
            to="somerole",
        )

        ```

    Yaml:

        ```yaml
        grants:
          - priv: "SELECT"
            on_table: "some_table"
            to: "some_role"
            grant_option: true
          - priv: "USAGE"
            on_schema: somedb.someschema
            to: somedb.somedbrole
          - priv:
              - SELECT
              - INSERT
              - DELETE
            on: FUTURE TABLES IN SCHEMA someschema
            to: somerole
          - priv: SELECT
            on: ALL IMAGE REPOSITORIES IN DATABASE somedb
            to: somerole
          # One inherited grant replaces an ALL + FUTURE pair
          - priv: SELECT
            on: INHERITED TABLES IN SCHEMA somedb.someschema
            to: somerole
          - priv: SELECT
            on: ALL TABLES IN DATABASE somedb
            inherited: true
            to: somerole
          - priv: SELECT
            on: INHERITED TABLES IN ACCOUNT
            to: somerole
        ```
    """

    resource_type = ResourceType.GRANT
    props = Props(
        to=IdentifierProp("to", eq=False, consume="role"),
        grant_option=FlagProp("with grant option"),
    )
    scope = AccountScope()
    spec = _Grant
    rest_of_privs = []
    rest_of_ons = []
    kwargs: dict

    def __init__(
        self,
        priv: Any = None,
        on: Any = None,
        to: Role = None,
        grant_option: bool = False,
        owner: str = None,
        inherited: bool = False,
        **kwargs,
    ):
        self.kwargs = kwargs.copy()
        self.kwargs["priv"] = priv
        self.kwargs["on"] = on
        self.kwargs["to"] = to
        self.kwargs["grant_option"] = grant_option
        self.kwargs["owner"] = owner
        self.kwargs["inherited"] = inherited

        kwargs.pop("_privs", None)
        to_type = kwargs.pop("to_type", None)

        if all([to_type, to]):
            to_type = ResourceType(to_type)
            to = ResourcePointer(name=to, resource_type=to_type)

        # Process priv and on shortcuts
        if isinstance(priv, list):
            if len(priv) > 0:
                self.rest_of_privs = priv[1:]
                priv = priv[0]
            else:
                raise ValueError("You must specify at least one privilege")
        if isinstance(on, list):
            # A list of `on:` items is one of two things:
            #
            # (1) A single grant whose target is described by a multi-element
            #     spec, like ["FUTURE", "TABLES", "SCHEMA", "db.schema"] or
            #     ["ALL", "TABLES", Schema(name=...)].
            # (2) Multiple grants — one per item — where each item is a
            #     complete `on` spec (e.g. ["warehouse FOO", "warehouse BAR"]
            #     or ["all schemas in database X", "future schemas in database X"]).
            #
            # Heuristic: form (1) starts with the keyword FUTURE, ALL, or INHERITED
            # as its first element. Anything else is form (2).
            first = on[0]
            first_is_grant_type_keyword = isinstance(first, str) and first.upper() in COLLECTION_GRANT_KEYWORDS
            for item in on:
                if isinstance(item, list):
                    if item[0].upper() not in COLLECTION_GRANT_KEYWORDS:
                        raise ValueError("You must specify a valid Grant Type when specifying a list of grants")
            has_many_ons = not first_is_grant_type_keyword
            if has_many_ons:
                self.rest_of_ons = on[1:]
                on = on[0]

        priv = priv.value if isinstance(priv, ParseableEnum) else priv

        if priv == "OWNERSHIP":
            raise ValueError("Grant does not support OWNERSHIP privilege")

        # Handle instantiation from data dict
        on_type = kwargs.pop("on_type", None)
        if on_type:
            on_type = ResourceType(on_type)

        # Collect on_ kwargs
        on_kwargs = {}
        for keyword, arg in kwargs.copy().items():
            if keyword.startswith("on_"):
                on_kwargs[keyword] = kwargs.pop(keyword)

        # Handle dynamic on_ kwargs
        grant_type = GrantType.OBJECT
        granted_in_ref = None
        items_type = None

        if on_kwargs:
            for keyword, arg in on_kwargs.items():
                if on is not None:
                    raise ValueError("You can only specify one 'on' parameter, multiple found")
                elif keyword.startswith("on_all"):
                    raise ValueError("Use on=['ALL', 'TABLES', Schema(name='...')] syntax for grants on all")
                elif keyword.startswith("on_future"):
                    raise ValueError("Use on=['FUTURE', 'TABLES', Schema(name='...')] syntax for future grants")
                else:
                    # Grant targeting a specific resource
                    # on_{resource} kwargs
                    # on_schema="foo" -> on=Schema(name="foo")
                    on = str(arg)
                    on_type = resource_type_for_label(keyword[3:])
        # Handle on= kwarg
        else:
            if on is None:
                raise ValueError("You must specify an 'on' parameter")
            elif isinstance(on, NamedResource):
                # It might make sense to explicitly fail if we can't fully resolve the resource
                on_type = on.resource_type
                on = str(on.fqn)
            elif isinstance(on, str) and on.upper() == "ACCOUNT":
                on = "ACCOUNT"
                on_type = ResourceType.ACCOUNT
            elif (
                isinstance(on, list)
                or isinstance(on, str)
                and (" IN " in on.upper() or any([e.value + " " in on.upper().replace("_", " ") for e in ResourceType]))
            ):
                if isinstance(on, list):
                    on_items = on
                else:
                    # Split the string while preserving case for the FQN part
                    # "SCHEMA db.schema" -> ["SCHEMA", "db.schema"]
                    # "FUTURE TABLES IN SCHEMA db.schema" -> ["FUTURE", "TABLES", "SCHEMA", "db.schema"]
                    # "GIT REPOSITORY db.schema.repo" -> ["GIT REPOSITORY", "db.schema.repo"]
                    # Multi-word resource types (GIT REPOSITORY, API INTEGRATION,
                    # NETWORK RULE, IMAGE REPOSITORY, etc.) are matched by looking
                    # ahead to consume consecutive words.
                    resource_type_values = {e.value for e in ResourceType}
                    multi_word_types = sorted(
                        (v for v in resource_type_values if " " in v),
                        key=lambda v: -len(v.split()),
                    )
                    parts = on.split(" ")
                    on_items = []
                    i = 0
                    while i < len(parts):
                        part = parts[i]
                        if part.upper() == "IN":
                            i += 1
                            continue
                        # Try to match a multi-word resource type first
                        # (e.g. "git repository" or "external access integration")
                        matched_multi = None
                        for mw in multi_word_types:
                            mw_words = mw.split()
                            if i + len(mw_words) <= len(parts):
                                candidate = " ".join(parts[i : i + len(mw_words)]).upper()
                                # Collection grants name the type in the plural ("CORTEX SEARCH
                                # SERVICES"); singularize the last word so a 3+-word type matches
                                # here as one item instead of splitting and tripping the count guard.
                                if candidate == mw or singularize(candidate) == mw:
                                    matched_multi = mw
                                    break
                        if matched_multi is not None:
                            on_items.append(matched_multi)
                            i += len(matched_multi.split())
                            continue
                        # Single-word matches: ResourceType values or
                        # GrantType.FUTURE / ALL / INHERITED keywords
                        part_normalized = part.upper().replace("_", " ")
                        if part_normalized in resource_type_values or part.upper() in COLLECTION_GRANT_KEYWORDS:
                            on_items.append(part_normalized)
                        elif part:
                            # This is likely the FQN - preserve case
                            on_items.append(part)
                        i += 1
                if len(on_items) < 2:
                    raise ValueError("You must specify at least three parameters: [grant_type, items_type, object]")
                elif on_items[0].upper() in [e.value for e in ResourceType]:
                    on_type = resource_type_for_label(on_items[0])
                    on = on_items[1]
                elif on_items[0].upper() in COLLECTION_GRANT_KEYWORDS:
                    grant_type = on_items[0]
                    in_object = on_items[-1]

                    if _is_account_container(on_items):
                        # "INHERITED TABLES IN ACCOUNT" -- the account is the container and
                        # has no name of its own. Only inherited grants can be scoped to
                        # the whole account; ALL and FUTURE grants cannot. Reject those here
                        # so it fails at plan time rather than rendering doubled-ACCOUNT SQL
                        # that only errors mid-apply. `inherited=True` upgrades an ALL grant to
                        # inherited later (also the from_sql round-trip path), so allow it.
                        if on_items[0].upper() != GrantType.INHERITED.value and not inherited:
                            raise ValueError(
                                f"{on_items[0]} grants cannot target the whole account; only inherited "
                                f"grants can be scoped to ACCOUNT. See {INHERITED_GRANT_DOCS}"
                            )
                        items_type = resource_type_for_label(singularize(" ".join(on_items[1:-1])))
                        on_type = ResourceType.ACCOUNT
                        on = "ACCOUNT"
                    elif isinstance(in_object, Resource):
                        if len(on_items) > 4:
                            raise ValueError("You must specify only three parameters: [grant_type, items_type, object]")

                        items_type = resource_type_for_label(singularize(" ".join(on_items[1:-1])))
                        on_type = in_object.resource_type
                        on = str(in_object.fqn)
                        if grant_type == GrantType.FUTURE:
                            granted_in_ref = in_object
                    else:
                        if len(on_items) > 5:
                            raise ValueError(
                                "You must specify only four parameters: [grant_type, items_type, object_type, object]"
                            )
                        items_type = resource_type_for_label(singularize(" ".join(on_items[1:-2])))
                        on_type = ResourceType(on_items[-2])
                        on = in_object
                        if grant_type == GrantType.FUTURE:
                            granted_in_ref = ResourcePointer(name=on, resource_type=on_type)

                else:
                    raise ValueError(f"Grant type {on_items[0]} not recognized.")

        if inherited:
            # `inherited: true` upgrades an ALL grant in place, so an existing
            # "all tables in database X" declaration becomes an inherited grant without
            # having to be rewritten.
            if GrantType(grant_type) not in (GrantType.ALL, GrantType.INHERITED):
                raise ValueError(
                    "inherited=True applies to grants on all objects in a container, "
                    f"e.g. on='ALL TABLES IN DATABASE somedb'. Got {grant_type}."
                )
            grant_type = GrantType.INHERITED

        if owner is None:
            # Hacky fix
            if on_type == ResourceType.SCHEMA and on.upper().startswith("SNOWFLAKE"):
                owner = "ACCOUNTADMIN"
            elif resource_type_is_integration(on_type):
                owner = "ACCOUNTADMIN"
            else:
                owner = "SYSADMIN"

        if to is None and kwargs.get("to_role"):
            to = kwargs.pop("to_role")

        super().__init__(**kwargs)
        self._data: _Grant = _Grant(
            priv=priv,
            on=on,
            on_type=on_type,
            items_type=items_type,
            to=to,
            grant_option=grant_option,
            grant_type=grant_type,
            owner=owner,
        )
        if granted_in_ref:
            self.requires(granted_in_ref)
        # _Grant names an external function as FUNCTION, so the target keeps the declared type.
        self._target = ResourcePointer(name=on, resource_type=on_type)
        self.requires(self._target)

    def __repr__(self):  # pragma: no cover
        priv = getattr(self._data, "priv", "")
        on = getattr(self._data, "on", "")
        to = getattr(self._data, "to", "")
        return f"{self.__class__.__name__}(priv={priv}, on={on}, to={to})"

    @classmethod
    def from_sql(cls, sql):
        parsed = parse_grant(sql)
        return cls(**parsed)

    @property
    def fqn(self):
        return grant_fqn(self._data)

    @property
    def on(self) -> str:
        return self._data.on

    @property
    def on_type(self) -> ResourceType:
        return self._data.on_type

    @property
    def target_type(self) -> ResourceType:
        """The declared type of the granted-on object. It differs from on_type, the type GRANT
        SQL names, only for an external function."""
        return self._target.resource_type

    @property
    def items_type(self) -> ResourceType:
        return self._data.items_type

    @property
    def grant_type(self) -> GrantType:
        return self._data.grant_type

    @property
    def to(self):
        return self._data.to

    @property
    def to_type(self) -> ResourceType:
        return self._data.to_type

    @property
    def priv(self):
        return self._data.priv

    def process_shortcuts(self):
        """When grant is created using a list of privileges or `on`s we need to create multiple grants."""
        grants = []
        for priv in self.rest_of_privs:
            for on in self.rest_of_ons:
                grants.append(Grant(**(self.kwargs | {"priv": priv, "on": on})))
            grants.append(Grant(**(self.kwargs | {"priv": priv})))
        for on in self.rest_of_ons:
            grants.append(Grant(**(self.kwargs | {"on": on})))
        return grants


def grant_fqn(grant: _Grant):
    if grant.items_type:
        collection = format_collection_string(grant.on, grant.items_type)
        on = f"{resource_label_for_type(grant.on_type)}/{collection}"
    else:
        on = f"{resource_label_for_type(grant.on_type)}/{grant.on}"
    if grant.to is None:
        raise ValueError(
            f"Grant 'to' field is None - grant details: priv={grant.priv}, on={grant.on}, on_type={grant.on_type}, to_type={grant.to_type}"
        )
    to = f"{resource_label_for_type(grant.to_type)}/{grant.to.fqn}"
    return FQN(
        name=ResourceName("GRANT"),
        params={
            "grant_type": grant.grant_type.value,
            "priv": grant.priv,
            "on": on,
            "to": to,
        },
    )


def grant_on_clause(grant: _Grant) -> str:
    """Render a collection grant's target as the `on:` string that recreates it."""
    items = pluralize(str(grant.items_type)).upper()
    if grant.on_type == ResourceType.ACCOUNT:
        container = "ACCOUNT"
    else:
        container = f"{str(grant.on_type).upper()} {grant.on}"
    return f"{grant.grant_type.value} {items} IN {container}"


def grant_yaml(data: dict):
    grant = _Grant(**data)
    resource_label = resource_label_for_type(grant.on_type)
    yml = {
        "priv": grant.priv,
        "to": str(grant.to.fqn),
        "to_type": str(grant.to_type),
        "grant_option": grant.grant_option,
    }
    if grant.items_type:
        yml["on"] = grant_on_clause(grant)
    else:
        yml[f"on_{resource_label}"] = grant.on
    return yml


# A temporary grant's FOR INTERVAL value: '<integer> <unit>', one unit only
# ('36 HOURS', not '1 DAY 12 HOURS'). Snowflake accepts singular and plural units.
_GRANT_INTERVAL = re.compile(r"^\s*(\d+)\s+(MINUTES?|HOURS?|DAYS?)\s*$", re.IGNORECASE)

# Canonical spelling of an UNTIL timestamp and of the expires_on value Snowflake
# reports: UTC, to the second, in one of the formats GRANT ROLE documents.
GRANT_EXPIRES_ON_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def normalize_grant_expiration(value: Union[str, datetime], *, allow_naive_datetime: bool = False) -> str:
    """
    The canonical string form of a role grant's expiration.

    Config's `until` and the `expires_on` column Snowflake reports are both run through
    this so a plan can compare them as strings. A string must carry a timezone, the same
    rule Snowflake applies to UNTIL. A naive datetime is rejected for config, where it is
    ambiguous; remote rows (TIMESTAMP_LTZ from the connector, or naive UTC fixtures) may
    pass allow_naive_datetime=True.
    """
    if isinstance(value, datetime):
        ts = value
    elif isinstance(value, str):
        text = value.strip()
        if text.upper().endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            ts = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(
                f"until must be a timestamp like '2026-01-01T00:00:00Z' or "
                f"'2026-01-01 00:00:00+00:00', got {value!r}"
            )
    else:
        raise ValueError(f"until must be a timestamp, got {value!r}")

    if ts.tzinfo is None:
        if isinstance(value, datetime) and allow_naive_datetime:
            ts = ts.replace(tzinfo=timezone.utc)
        else:
            raise ValueError(
                f"until must include a timezone designator ('Z' or an offset like '+00:00'), got {value!r}"
            )
    return ts.astimezone(timezone.utc).strftime(GRANT_EXPIRES_ON_FORMAT)


def normalize_grant_interval(value: str) -> str:
    """The canonical string form of a role grant's FOR INTERVAL value."""
    match = _GRANT_INTERVAL.match(str(value))
    if match is None or int(match.group(1)) < 1:
        raise ValueError(f"for_interval must be '<integer> <MINUTES|HOURS|DAYS>', e.g. '24 HOURS'. Got {value!r}")
    return f"{int(match.group(1))} {match.group(2).upper()}"


@dataclass(unsafe_hash=True)
class _RoleGrant(ResourceSpec):
    role: Role
    to_role: Role = None
    to_user: User = None
    # Snowflake reports an absolute expires_on rather than the relative interval a grant
    # was created with, so for_interval itself can't be compared without reporting drift
    # on every plan. Config wins, and has_expiration catches the case that matters: an
    # expiration added to, or dropped from, a grant that already exists.
    # Any because validation happens after var-aware coercion below: ints and other bad
    # YAML values must reach normalize_grant_interval and fail with its useful error.
    for_interval: Any = field(default=None, metadata={"fetchable": False})
    until: Union[str, datetime] = None
    has_expiration: bool = field(default=False, init=False)

    def __post_init__(self):
        super().__post_init__()
        if self.to_role is not None and self.to_user is not None:
            raise ValueError("You can only grant to a role or a user, not both")
        if self.to_role is None and self.to_user is None:
            raise ValueError("You must specify a role or a user to grant to")

        # Timed grants are only supported for user-role grants. Snowflake rejects
        # FOR INTERVAL/UNTIL on a grant to a role or to a database role.
        if self.for_interval is not None or self.until is not None:
            if self.to_user is None:
                raise ValueError("for_interval and until can only be used on a grant of a role to a user")
            if self.for_interval is not None and self.until is not None:
                raise ValueError("Only one of for_interval or until can be set")
        if isinstance(self.for_interval, str) and string_contains_var(self.for_interval):
            self.for_interval = VarString(self.for_interval)
        if self.for_interval is not None and not isinstance(self.for_interval, VarString):
            self.for_interval = normalize_grant_interval(self.for_interval)
        # An until that is still a VarString is a template; it is normalized in
        # to_dict once vars resolve, same as a raw string or datetime value.
        if isinstance(self.until, (str, datetime)):
            self.until = normalize_grant_expiration(self.until)

    def to_dict(self, account_edition: AccountEdition):
        serialized = super().to_dict(account_edition)
        until = serialized.get("until")
        # Vars resolve after __post_init__, so an until that was a template reaches
        # here as a raw string; remote state is already normalized, so both sides
        # must agree on the canonical form before a plan compares them.
        if until is not None and not isinstance(until, VarString):
            serialized["until"] = normalize_grant_expiration(until)
        for_interval = serialized.get("for_interval")
        if for_interval is not None and not isinstance(for_interval, VarString):
            serialized["for_interval"] = normalize_grant_interval(for_interval)
        serialized["has_expiration"] = serialized.get("for_interval") is not None or serialized.get("until") is not None
        return serialized


class RoleGrant(Resource):
    """
    Description:
        Represents a grant of a role to another role or user in Snowflake.

    Snowflake Docs:
        https://docs.snowflake.com/en/sql-reference/sql/grant-role

    Fields:
        role (string or Role, required): The role to be granted.
        to_role (string or Role): The role to which the role is granted.
        to_user (string or User): The user to which the role is granted.
        for_interval (string): How long a grant to a user lasts before it expires,
            e.g. "24 HOURS" or "30 MINUTES". Snowflake reports only the absolute
            expiration, so the interval itself is not compared: the grant keeps the
            window it was created with until it lapses, at which point the next apply
            re-grants it. For the same reason, switching an active grant from `until`
            to `for_interval` produces no diff until the existing grant lapses.
        until (string): When a grant to a user expires, as a timestamp with a timezone,
            e.g. "2027-01-01T00:00:00Z". Once the timestamp passes, plans skip creating
            the grant (with a warning) rather than re-granting or failing; setting a
            past `until` on a still-active grant raises a plan error. Cannot be combined
            with for_interval.

    Python:

        ```python
        # Grant to Role:
        role_grant = RoleGrant(role="somerole", to_role="someotherrole")
        role_grant = RoleGrant(role="somerole", to=Role(name="someotherrole"))

        # Grant to User:
        role_grant = RoleGrant(role="somerole", to_user="someuser")
        role_grant = RoleGrant(role="somerole", to=User(name="someuser"))

        # Grant to User for a limited time (GRANT ROLE ... FOR INTERVAL / UNTIL):
        role_grant = RoleGrant(role="oncall", to_user="someuser", for_interval="24 HOURS")
        role_grant = RoleGrant(role="oncall", to_user="otheruser", until="2027-01-01T00:00:00Z")
        ```

    Yaml:

        ```yaml
        role_grants:
          - role: somerole
            to_role: someotherrole
          - role: somerole
            to_user: someuser
          - role: oncall
            to_user: someuser
            for_interval: 24 HOURS
          - role: oncall
            to_user: otheruser
            until: "2027-01-01T00:00:00Z"
        ```
    """

    resource_type = ResourceType.ROLE_GRANT
    props = Props(
        role=IdentifierProp("role", eq=False),
        to_role=IdentifierProp("to role", eq=False),
        to_user=IdentifierProp("to user", eq=False),
    )
    scope = AccountScope()
    spec = _RoleGrant

    def __init__(
        self,
        role: Role,
        to_role: Role = None,
        to_user: User = None,
        for_interval: str = None,
        until: Union[str, datetime] = None,
        **kwargs,
    ):
        """
        Usage
        -----

        Grant to Role:
        >>> RoleGrant(role="somerole", to_role="someotherrole")
        >>> RoleGrant(role="somerole", to=Role(name="someuser"))

        Grant to User:
        >>> RoleGrant(role="somerole", to_user="someuser")
        >>> RoleGrant(role="somerole", to=User(name="someuser"))
        """

        to = kwargs.pop("to", None)
        if to:
            if to_role or to_user:
                raise ValueError("You can only grant to a role or a user, not both")
            if isinstance(to, Role):
                to_role = to
            elif isinstance(to, User):
                to_user = to
            else:
                raise ValueError("You can only grant to a role or a user")

        super().__init__(**kwargs)
        self._data: _RoleGrant = _RoleGrant(
            role=role,
            to_role=to_role,
            to_user=to_user,
            for_interval=for_interval,
            until=until,
            # owner=owner,
        )
        self.requires(
            self._data.role,
            self._data.to_role,
            self._data.to_user,
        )

    @classmethod
    def from_sql(cls, sql):
        props = parse_grant(sql)
        return RoleGrant(**props)

    def __repr__(self):  # pragma: no cover
        role = getattr(self._data, "role", "")
        to_role = getattr(self._data, "to_role", "")
        to_user = getattr(self._data, "to_user", "")
        to = to_role or to_user
        return f"RoleGrant(role={role}, to={to})"

    @property
    def fqn(self):
        return role_grant_fqn(self._data)

    @property
    def role(self) -> Role:
        return self._data.role

    @property
    def to(self) -> Union[Role, User]:
        return self._data.to_role or self._data.to_user


def role_grant_fqn(role_grant: _RoleGrant):
    subject = "user" if role_grant.to_user else "role"
    name = role_grant.to_user.name if role_grant.to_user else role_grant.to_role.name
    return FQN(
        name=role_grant.role.name,
        params={subject: name},
    )


@dataclass(unsafe_hash=True)
class _DatabaseRoleGrant(ResourceSpec):
    database_role: DatabaseRole
    to_role: Role = None
    to_database_role: DatabaseRole = None

    def __post_init__(self):
        super().__post_init__()
        if self.to_role is not None and self.to_database_role is not None:
            raise ValueError("You can only grant to a role or a database role, not both")
        if self.to_role is None and self.to_database_role is None:
            raise ValueError("You must specify a role or a database role to grant to")


class DatabaseRoleGrant(Resource):
    """
    Description:
        Represents a grant of a database role to another role or database role in Snowflake.

    Snowflake Docs:
        https://docs.snowflake.com/en/sql-reference/sql/grant-database-role

    Fields:
        database_role (string or Role, required): The database role to be granted.
        to_role (string or Role): The role to which the database role is granted.
        to_database_role (string or User): The database role to which the database role is granted.

    Python:

        ```python
        # Grant to Database Role:
        role_grant = DatabaseRoleGrant(database_role="somedb.somerole", to_database_role="somedb.someotherrole")
        role_grant = DatabaseRoleGrant(database_role="somedb.somerole", to=DatabaseRole(database="somedb", name="someotherrole"))

        # Grant to Role:
        role_grant = DatabaseRoleGrant(database_role="somedb.somerole", to_role="somerole")
        role_grant = DatabaseRoleGrant(database_role="somedb.somerole", to=Role(name="somerole"))
        ```

    Yaml:

        ```yaml
        database_role_grants:
          - database_role: somedb.somerole
            to_database_role: somedb.someotherrole
          - database_role: somedb.somerole
            to_role: somerole

          # `roles` and `database_roles` grant the same database role to several
          # targets, and both kinds may appear in one entry
          - database_role: somedb.somerole
            roles:
              - analyst
              - loader
            database_roles:
              - somedb.someotherrole
        ```
    """

    resource_type = ResourceType.DATABASE_ROLE_GRANT
    props = Props(
        database_role=IdentifierProp("database role", eq=False),
        to_role=IdentifierProp("to role", eq=False),
    )
    scope = AccountScope()
    spec = _DatabaseRoleGrant

    def __init__(
        self,
        database_role: str,
        to_role: str = None,
        to_database_role: str = None,
        **kwargs,
    ):

        to = kwargs.pop("to", None)
        if to:
            if to_role or to_database_role:
                raise ValueError("You can't specify both to_role and to_database_role")
            if isinstance(to, Role):
                to_role = to
            elif isinstance(to, DatabaseRole):
                to_database_role = to
            else:
                raise ValueError("You can only grant to a role")

        super().__init__(**kwargs)
        self._data: _DatabaseRoleGrant = _DatabaseRoleGrant(
            database_role=database_role,
            to_role=to_role,
            to_database_role=to_database_role,
        )
        self.requires(
            self._data.database_role,
            self._data.to_role,
            self._data.to_database_role,
        )

    def __repr__(self):  # pragma: no cover
        database_role = getattr(self._data, "database_role", "")
        to_role = getattr(self._data, "to_role", "")
        to_database_role = getattr(self._data, "to_database_role", "")
        to = to_role or to_database_role
        return f"DatabaseRoleGrant(database_role={database_role}, to={to})"

    @property
    def fqn(self):
        return database_role_grant_fqn(self._data)

    @property
    def database_role(self) -> DatabaseRole:
        return self._data.database_role

    @property
    def to(self) -> Union[Role, DatabaseRole]:
        return self._data.to_role or self._data.to_database_role


def database_role_grant_fqn(database_role_grant: _DatabaseRoleGrant):
    subject = "role" if database_role_grant.to_role else "database_role"
    name = (
        database_role_grant.to_role.name
        if database_role_grant.to_role
        else str(database_role_grant.to_database_role.fqn)
    )
    return FQN(
        name=database_role_grant.database_role.name,
        database=database_role_grant.database_role.database,
        params={subject: name},
    )
