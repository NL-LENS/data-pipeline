from data_pipeline.silver import SilverConfig

rinpersoons_filter = {"RINPERSOONS": "R"}
households_filter = {"RINPERSOONSHKW": "R"}
rinpersoon_key = {"person": ["RINPERSOON"]}
household_key = {"household": ["RINPERSOONHKW"]}  # not RINPERSOONSHKW. make consistent with the filter.

spolisbus_time_cols = [
    "SDATUMAANVANGIKO",
    "SDATUMEINDEIKO",
    "SDATUMAANVANGIKVORG",
    "SDATUMAANVANGIKV",
    "SDATUMEINDEIKV",
]

event_dict = {
    "INCOME": (
        "INPATAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            secondary_keys=household_key,
            event_name="INCOME",
            filter_col=rinpersoons_filter,
            date_cols=[],
            drop_cols=[],
            event_date_col=None,
            apply_event_date="01-01",
        ),
    ),
    "SPOLISBUS_BASE": (
        "SPOLISBUS",
        # NOTE: ignores SCAO_CRYPT. not in config. SLHNR_crypt not in simulated data.
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="SPOLISBUS_BASE",
            secondary_keys={"company": "SBEID", "job": "IKVID", "fiscal_company": "SLHNR_crypt"},
            filter_col=rinpersoons_filter,
            date_cols=spolisbus_time_cols,
            event_date_col="SDATUMAANVANGIKO",
            date_col_fmt="%Y%m%d",
        ),
    ),
    "PERSON_ADDRESS": (
        "GBAADRESOBJECTBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PERSON_ADDRESS",
            secondary_keys={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            filter_col=rinpersoons_filter,
            date_cols=["GBADATUMAANVANGADRESHOUDING", "GBADATUMEINDEADRESHOUDING"],
            event_date_col="GBADATUMAANVANGADRESHOUDING",
            date_col_fmt="%Y%m%d",
        ),
    ),
    "HOUSE_MUNICIPALITY": (
        "VSLGWBTAB",
        SilverConfig(
            primary_key={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            event_name="HOUSE_MUNICIPALITY",
            secondary_keys={"municipality": "GEM2025"},
            apply_event_date="01-01",
        ),
    ),
    "SECMBUS": (
        "SECMBUS",
        # NOTE: ignores ONDERWIJSNR_CRYPT. according to the pdf, it's only
        # non-empty for persons not in the GBA (ie, foreign students)
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="SECMBUS",
            secondary_keys=None,
            filter_col=rinpersoons_filter,
            date_cols=["AANVSECM", "EINDSECM"],
            event_date_col="AANVSECM",
            apply_event_date=None,
            date_col_fmt="%Y%m%d",
        ),
    ),
    "WEALTH": (
        "VEHTAB",
        SilverConfig(
            primary_key=household_key, event_name="WEALTH", filter_col=households_filter, apply_event_date="01-01"
        ),
    ),
    "DIVORCE1": (
        "GBASCHEIDINGENMASSATAB",
        SilverConfig(
            primary_key={"person": ["RINPERSOONPARTNER1S", "RINPERSOONSPARTNER1S"]},
            event_name="DIVORCE",
            secondary_keys={"person": ["RINPERSOONPARTNER2S", "RINPERSOONSPARTNER2S"]},
            date_cols=["DATUMSCHEIDING"],
            event_date_col="DATUMSCHEIDING",
            date_col_fmt="%Y%m%d",
            custom_missing={"DATUMSCHEIDING": [88888888]},
        ),
    ),
    "DIVORCE2": (
        "GBASCHEIDINGENMASSATAB",
        SilverConfig(
            primary_key={"person": ["RINPERSOONPARTNER2S", "RINPERSOONSPARTNER2S"]},
            secondary_keys={"person": ["RINPERSOONPARTNER1S", "RINPERSOONSPARTNER1S"]},
            event_name="DIVORCE",
            date_cols=["DATUMSCHEIDING"],
            event_date_col="DATUMSCHEIDING",
            date_col_fmt="%Y%m%d",
            custom_missing={"DATUMSCHEIDING": [88888888]},
        ),
    ),
    "EDUCATION": (
        "HOOGSTEOPLTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="EDUCATION",
            filter_col=rinpersoons_filter,
            apply_event_date="10-01",
        ),
    ),
    "HH_INCOME": (
        "INHATAB",
        SilverConfig(
            primary_key=household_key,
            event_name="HH_INCOME",
            filter_col=None,
            apply_event_date="01-01",
        ),
    ),
    "PERSON_REGISTRATION": (
        "GBAPERSOONTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PERSON_REGISTRATION",
            filter_col=rinpersoons_filter,
            apply_event_date="12-31",
        ),
    ),
    "CHILDRENPARENTS": (
        "KINDOUDERTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="CHILDRENPARENTS",
            secondary_keys={
                "mother": ["RINPERSOONMA", "RINPERSOONSMA"],
                "father": ["RINPERSOONPA", "RINPERSOONSPA"],
            },
            filter_col=rinpersoons_filter,
            apply_event_date="01-01",
        ),
    ),
    "DEATH": (
        "VRLGBAOVERLIJDENTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="DEATH",
            filter_col=rinpersoons_filter,
            date_cols=["VRLGBADATUMOVERLIJDEN"],
            event_date_col="VRLGBADATUMOVERLIJDEN",
            date_col_fmt="%Y%m%d",
        ),
    ),
    "PARTNERSHIP_START": (
        "GBAVERBINTENISPARTNERBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PARTNERSHIP_START",
            secondary_keys={"person": ["RINPERSOONVERBINTENISP", "RINPERSOONSVERBINTENISP"]},
            filter_col=rinpersoons_filter,
            date_cols=["AANVANGVERBINTENIS", "EINDEVERBINTENIS"],
            event_date_col="AANVANGVERBINTENIS",
            date_col_fmt="%Y%m%d",
        ),
    ),
    "PARTNERSHIP_END": (
        "GBAVERBINTENISPARTNERBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PARTNERSHIP_END",
            secondary_keys={"person": ["RINPERSOONVERBINTENISP", "RINPERSOONSVERBINTENISP"]},
            filter_col=rinpersoons_filter,
            date_cols=["AANVANGVERBINTENIS", "EINDEVERBINTENIS"],
            event_date_col="EINDEVERBINTENIS",
            date_col_fmt="%Y%m%d",
            custom_missing={"EINDEVERBINTENIS": ["88888888"]},
        ),
    ),
    "HOUSEHOLD_START": (
        "GBAHUISHOUDENS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="HOUSEHOLD_START",
            secondary_keys={"household": "HUISHOUDNR"},
            filter_col=rinpersoons_filter,
            date_cols=["DATUMAANVANGHH", "DATUMEINDEHH"],
            event_date_col="DATUMAANVANGHH",
            date_col_fmt="%Y%m%d",
        ),
    ),
    "HOUSEHOLD_END": (
        "GBAHUISHOUDENS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="HOUSEHOLD_END",
            secondary_keys={"household": "HUISHOUDNR"},
            filter_col=rinpersoons_filter,
            date_cols=["DATUMAANVANGHH", "DATUMEINDEHH"],
            event_date_col="DATUMEINDEHH",
            date_col_fmt="%Y%m%d",
        ),
    ),
    # NOTE: inconsistent config from Javier. We may not have all necessary datasets
    "HOUSE_OWNERSHIP": (
        "EIGENDOMTAB",
        SilverConfig(
            primary_key={"person": ["RINEIGENAAR", "SOORTRINEIGENAAR"]},
            event_name="HOUSE_OWNERSHIP",
            secondary_keys={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            filter_col=None,
            apply_event_date="01-01",
        ),
    ),
}

# AI-generated (Claude Opus 5.5)
# Regular expressions that the file name must fully match, for events whose folder holds
# more than one dataset. Events not listed here take every file in their folder.
filename_patterns: dict[str, str] = {}

# AI-generated (Claude Opus 5.5)
# NCO: one event per school type and school year, for each pupil enrolled in that school year.
# The NCO files have no dates; 1 October is the reference date CBS uses for enrolments, and lies
# within the school year of every school type (from 1 August, or 1 September for HBO and WO).
# Column names are upper case, as in bronze. SO and VAVO have no institution code.
nco_school_id_columns = {
    "PO": "WPOBRIN_VERSL",
    "SO": None,
    "VO": "BRIN_CRYPT",
    "VAVO": None,
    "MBO": "BRINMBO_CRYPT",
    "HBO": "BRINHBO_CRYPT",
    "WO": "BRINWO_CRYPT",
}
for school_type, school_id_column in nco_school_id_columns.items():
    enrolment_event = f"ENROLMENT_{school_type}"
    event_dict[enrolment_event] = (
        "EDUCATION_NCO",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name=enrolment_event,
            secondary_keys={"school": school_id_column} if school_id_column else None,
            filter_col=rinpersoons_filter,
            apply_event_date="10-01",
        ),
    )
    # NCOVO2024DEF.sav, but not NCOVORUG2024.sav or NCOVAVO2024DEF.sav
    filename_patterns[enrolment_event] = rf"(?i)NCO{school_type}\d{{4}}DEF\.sav"
