from data_pipeline.silver import SilverConfig

rinpersoons_filter = None
households_filter = None
rinpersoon_key = {"person": ["RINPERSOON", "RINPERSOONS"]}
household_key = {"household": ["RINPERSOONHKW", "RINPERSOONSHKW"]}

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
            event_name="INCOME",
            filter_col=rinpersoons_filter,
            time_cols=[],
            drop_cols=["RINPERSOONHKW"],
            secondary_keys=None,
            event_time_col=None,
            apply_event_time="01-01",
        ),
    ),
    "JOB_START": (
        "SPOLISBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="JOB_START",
            secondary_keys={"company": "SBEID"},
            filter_col=rinpersoons_filter,
            time_cols=spolisbus_time_cols,
            event_time_col="SDATUMAANVANGIKO",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "JOB_END": (
        "SPOLISBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="JOB_END",
            secondary_keys={"company": "SBEID"},
            filter_col=rinpersoons_filter,
            time_cols=spolisbus_time_cols,
            event_time_col="SDATUMEINDEIKO",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "PERSON_ADDRESS": (
        "GBAADRESOBJECTBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PERSON_ADDRESS",
            secondary_keys={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            filter_col=rinpersoons_filter,
            time_cols=["GBADATUMAANVANGADRESHOUDING", "GBAEINDEADRESHOUDING"],
            event_time_col="GBADATUMAANVANGADRESHOUDING",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    # TODO: error - need to reprocess bronze. gem2026 not found?
    "HOUSE_MUNICIPALITY": (
        "VSLGWBTAB",
        SilverConfig(
            primary_key={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            event_name="HOUSE_MUNICIPALITY",
            secondary_keys={"municipality": "GEM2025"},
            apply_event_time="01-01",
        ),
    ),
    # TODO: bronze file missing, mismatch with config file? onderwijs_crypt not in columns?
    "SECMBUS": (
        "SECMBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="SECMBUS",
            secondary_keys=None,
            filter_col=rinpersoons_filter,
            time_cols=None,
            event_time_col=None,
            apply_event_time=None,
            event_time_col_fmt=None,
        ),
    ),
    "WEALTH": (
        "VEHTAB",
        SilverConfig(
            primary_key=household_key, event_name="WEALTH", filter_col=households_filter, apply_event_time="01-01"
        ),
    ),
    "DIVORCE1": (
        "GBASCHEIDINGENMASSATAB",
        SilverConfig(
            primary_key={"person": ["RINPERSOONPARTNER1S", "RINPERSOONSPARTNER1S"]},
            event_name="DIVORCE",
            secondary_keys={"person": ["RINPERSOONPARTNER2S", "RINPERSOONSPARTNER2S"]},
            time_cols=["DATUMSCHEIDING"],
            event_time_col="DATUMSCHEIDING",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "DIVORCE2": (
        "GBASCHEIDINGENMASSATAB",
        SilverConfig(
            primary_key={"person": ["RINPERSOONPARTNER2S", "RINPERSOONSPARTNER2S"]},
            secondary_keys={"person": ["RINPERSOONPARTNER1S", "RINPERSOONSPARTNER1S"]},
            event_name="DIVORCE",
            time_cols=["DATUMSCHEIDING"],
            event_time_col="DATUMSCHEIDING",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "EDUCATION": (
        "HOOGSTEOPLTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="EDUCATION",
            filter_col=rinpersoons_filter,
            apply_event_time="10-01",
        ),
    ),
    "HH_INCOME": (
        "INHATAB",
        SilverConfig(
            primary_key=household_key,
            event_name="HH_INCOME",
            filter_col=None,  # TODO: are HH keys unique per file?
            apply_event_time="01-01",
        ),
    ),
    "PERSON_REGISTRATION": (
        "GBAPERSOONTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PERSON_REGISTRATION",
            filter_col=rinpersoons_filter,
            apply_event_time="12-31",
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
            apply_event_time="01-01",
        ),
    ),
    # TODO: bronze file missing
    "DEATH": (
        "VRLGBAOVERLIJDENTAB",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="DEATH",
            filter_col=rinpersoons_filter,
            time_cols=["VRLGBADATUMOVERLIJDEN"],
            event_time_col="VRLGBADATUMOVERLIJDEN",
            event_time_col_fmt="%Y%m%d",  # TODO: check
        ),
    ),
    "PARTNERSHIP_START": (
        "GBAVERBINTENISPARTNERBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PARTNERSHIP_START",
            secondary_keys={"person": ["RINPERSOONVERBINTENISP", "RINPERSOONSVERBINTENISP"]},
            filter_col=rinpersoons_filter,
            time_cols=["AANVANGVERBINTENIS", "EINDEVERBINTENIS"],
            event_time_col="AANVANGVERBINTENIS",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    # TODO: right-censored spels ahve "888888888"; add functionality to filter those out?
    "PARTNERSHIP_END": (
        "GBAVERBINTENISPARTNERBUS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="PARTNERSHIP_END",
            secondary_keys={"person": ["RINPERSOONVERBINTENISP", "RINPERSOONSVERBINTENISP"]},
            filter_col=rinpersoons_filter,
            time_cols=["AANVANGVERBINTENIS", "EINDEVERBINTENIS"],
            event_time_col="EINDEVERBINTENIS",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "HOUSEHOLD_START": (
        "GBAHUISHOUDENS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="HOUSEHOLD_START",
            secondary_keys={"household": "HUISHOUDNR"},
            filter_col=rinpersoons_filter,
            time_cols=["DATUMAANVANGHH", "DATUMEINDEHH"],
            event_time_col="DATUMAANVANGHH",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    "HOUSEHOLD_END": (
        "GBAHUISHOUDENS",
        SilverConfig(
            primary_key=rinpersoon_key,
            event_name="HOUSEHOLD_END",
            secondary_keys={"household": "HUISHOUDNR"},
            filter_col=rinpersoons_filter,
            time_cols=["DATUMAANVANGHH", "DATUMEINDEHH"],
            event_time_col="DATUMEINDEHH",
            event_time_col_fmt="%Y%m%d",
        ),
    ),
    # TODO: inconsistent config from Javier
    "HOUSE_OWNERSHIP": (
        "EIGENDOMTAB",
        SilverConfig(
            primary_key={"person": ["RINEIGENAAR", "SOORTRINEIGENAAR"]},
            event_name="HOUSE_OWNERSHIP",
            secondary_keys={"dwelling": ["RINOBJECTNUMMER", "SOORTOBJECTNUMMER"]},
            filter_col=None,
            apply_event_time="01-01",
        ),
    ),
}

# TODO: check all todos
