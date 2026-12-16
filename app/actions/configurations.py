from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions

from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# How far back a tracker's points are read the first time it is seen, as in Gundi v1.
DEFAULT_LOOKBACK_DAYS = 7

# The iTrack API root, over https: v1 used http, sending the password in clear; the host serves the same API over
# https with a valid certificate (checked 2026-12-15). The test account's host; whether every customer uses it is to
# confirm with the prod query (plan.md section 0). The portal shows no base URL for this type
# (gundi-portal's TYPES_WITH_REQUIRED_BASE_URL), so the address is set here, with the credentials, as Wells Fargo does.
DEFAULT_ENDPOINT = "https://api.itrack.live"


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    endpoint: str = Field(
        DEFAULT_ENDPOINT,
        title="Connection URL",
        description=(
            f"The iTrack API address. Leave it as {DEFAULT_ENDPOINT} unless iTrack gave the account another one. "
            "It must start with https://."
        ),
        # Masked in activity events (the template's redaction reads writeOnly; the portal form is unchanged): a
        # user name or password typed into the address would otherwise go out in clear with every failure event.
        writeOnly=True,
    )
    login: str = Field(
        ...,
        title="Login",
        description="The login of the iTrack account the trackers are registered to (often an email address).",
    )
    password: SecretStr = Field(
        ...,
        title="Password",
        description="The password of the iTrack account.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["endpoint", "login", "password"],
    )

    @validator("endpoint", pre=True, always=True)
    def blank_endpoint_is_the_default(cls, value):
        # The portal saves a cleared field as "", and settings saved before the field existed have none. Whether
        # the address can be used is checked when it is, so the connection test can say what's wrong with it.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_ENDPOINT
        return value.strip() if isinstance(value, str) else value

    @validator("login")
    def login_is_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("the login must not be blank")
        # A login pasted with a space or a newline at either end would be refused as wrong credentials, and a
        # refused login pauses the connection.
        return value.strip()

    @validator("password")
    def password_is_not_blank(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("the password must not be blank")
        return value


# v1 got a subject type from Gundi v1's device-group settings, filled in by routing; v2 routing doesn't, so without
# one EarthRanger makes new subjects rangers. iTrack tracks vehicles. (As Wells Fargo, iTrackLive and Gestfrota.)
DEFAULT_SUBJECT_TYPE = "truck"
SUBJECT_TYPE_MAX_LENGTH = 40  # EarthRanger's SubjectSubType.value; a longer one fails at EarthRanger, not in the form


class PullObservationsConfig(PullActionConfiguration):
    initial_lookback_days: int = Field(
        DEFAULT_LOOKBACK_DAYS,
        title="Days to look back on the first run",
        ge=1,
        le=7,
        description="How many days of each tracker's points to bring in the first time the tracker is seen.",
    )

    subject_type: str = Field(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        max_length=SUBJECT_TYPE_MAX_LENGTH,
        description=(
            "The EarthRanger subject type given to trackers seen for the first time, for example car or truck. "
            "Defaults to truck. Subjects already in EarthRanger keep their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days", "subject_type"],
    )

    @validator("subject_type", pre=True, always=True)
    def blank_subject_type_is_the_default(cls, value):
        # The portal saves a cleared field as "", and Gundi drops an empty subject type, which would leave
        # new subjects as EarthRanger's default (rangers) again.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SUBJECT_TYPE
        # EarthRanger's subtype values are lowercase slugs, and it creates a missing one on demand from the exact
        # value, so "Truck" would make new vehicles a separate, unconfigured subtype rather than trucks.
        return value.strip().lower() if isinstance(value, str) else value
