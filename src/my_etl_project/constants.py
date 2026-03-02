# src/my_etl_project/constants.py
import os
from typing import Dict, Tuple

S3_BUCKET = "ftf-etl"
S3_PREFIX_BASE = "exchange_drugs"
S3_LOG_PREFIX = f"{S3_PREFIX_BASE}/logs/"
JSON_LOG_KEY = f"{S3_LOG_PREFIX}structured_logs.jsonl"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")

PUF_FOLDERS = [
    f"{S3_PREFIX_BASE}/MR-PUF/FED/",
    f"{S3_PREFIX_BASE}/MR-PUF/GA/",
]

CENTENE_PLANS_URL = "https://api.centene.com/ambetter/reference/plans.json"
CENTENE_S3_KEY = f"{S3_PREFIX_BASE}/Plans/FED/ALL_STATES_CENTENE_AMB_PLANS.json"

URL_RULES: dict[Tuple[str, str, str], str] = {
    # -------- PLANS --------
    ("plans", "GA", "83761"): "https://www.alliantplans.com/json/Plans_GA_2026.json",

    ("plans", "FL", "16842"): "http://www.bcbsfl.com/DocumentLibrary/Providers/cms/plans_2026.json",
    ("plans", "FL", "19898"): "https://shc-p-001.sitecorecontenthub.cloud/api/public/content/py2026-plan.json",
    ("plans", "FL", "30252"): "http://www.bcbsfl.com/DocumentLibrary/Providers/cms/plans_2026.json",
    ("plans", "LA", "98780"): "https://chppayment.christushealth.org/workfiles/json/LAPlans2026.json",
    ("plans", "TX", "66252"): "https://chppayment.christushealth.org/workfiles/json/TXPlans2026.json",
    ("plans", "UT", "42261"): "https://doc.uhealthplan.utah.edu/individual/json/42261_UT_Plans_2026.json",
    ("plans", "UT", "68781"): "https://ebu.intermountainhealthcare.org/shprovider/ut_exchange_plans.json",

    ("plans", "AK", "73836"): "https://www.modahealth.com/cms-data/plans-AK.json",
    ("plans", "OR", "39424"): "https://www.modahealth.com/cms-data/plans-OR.json",
    ("plans", "TX", "17933"): "https://www.modahealth.com/cms-data/plans-TX.json",

    ("plans", "FL", "44228"): "https://www22.elevancehealth.com/cms/PLANS_FL.json",
    ("plans", "IN", "17575"): "https://www22.elevancehealth.com/cms/PLANS_IN.json",
    ("plans", "MO", "32753"): "https://www22.elevancehealth.com/cms/PLANS_MO.json",
    ("plans", "NH", "57601"): "https://www22.elevancehealth.com/cms/PLANS_NH.json",
    ("plans", "NH", "96751"): "https://www22.elevancehealth.com/cms/PLANS_NH.json",
    ("plans", "OH", "29276"): "https://www22.elevancehealth.com/cms/PLANS_OH.json",
    ("plans", "TX", "47501"): "https://www22.elevancehealth.com/cms/PLANS_TX.json",
    ("plans", "WI", "79475"): "https://www22.elevancehealth.com/cms/PLANS_WI.json",

    ("plans", "IN", "54192"): "https://www.caresource.com/vendor/cms/data/20260120/plans_IN.json",
    ("plans", "OH", "77552"): "https://www.caresource.com/vendor/cms/data/20260120/plans_OH.json",
    ("plans", "WI", "87416"): "https://www.caresource.com/vendor/cms/data/20260120/plans_WI.json",
    ("plans", "WV", "50328"): "https://www.caresource.com/vendor/cms/data/20260120/plans_WV.json",

    ("plans", "AL", "69461"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_AL.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "AZ", "40702"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_AZ.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "FL", "68398"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_FL.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "IA", "56610"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_IA.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "IN", "72850"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_IN.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "KS", "94968"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_KS.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "LA", "69842"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_LA.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "MI", "71667"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_MI.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "MO", "95426"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_MO.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "MS", "97560"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_MS.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "NC", "54332"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_NC.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "NE", "73102"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_NE.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "OH", "33931"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_OH.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "OK", "45480"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_OK.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "SC", "33764"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_SC.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "TN", "69443"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_TN.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "TX", "40224"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_TX.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "WI", "80180"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_WI.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",
    ("plans", "WY", "49714"): "https://mrfuiproddatalake.blob.core.windows.net/cmsmrfui/ui/ifp/plans/JSON_PLANS_WY.json?sv=2022-11-02&ss=bfqt&srt=sco&sp=rwlacupx&se=2028-01-07T15:34:39Z&st=2025-01-22T07:34:39Z&spr=https&sig=Mbk4UhtvPhpT9H6WdvdlCwOxNNiNcplYeJMn5Y0E5bE%3D",


    # -------- FORMULARY --------
    ("formulary", "AK", "73836"): "https://www.modahealth.com/cms-data/drugs-AK.json",
    ("formulary", "OR", "39424"): "https://www.modahealth.com/cms-data/drugs-OR.json",
    ("formulary", "TX", "17933"): "https://www.modahealth.com/cms-data/drugs-TX.json",

    ("formulary", "AL", "53932"): "https://api.centene.com/ambetter/reference/drugs-AMB-AL.json",
    ("formulary", "AR", "37903"): "https://api.centene.com/ambetter/reference/drugs-AMB-AR.json",
    ("formulary", "AR", "62141"): "https://api.centene.com/ambetter/reference/drugs-AMB-AR.json",
    ("formulary", "AR", "70525"): "https://api.centene.com/ambetter/reference/drugs-AMB-AR.json",
    ("formulary", "AZ", "91450"): "https://api.centene.com/ambetter/reference/drugs-AMB-AZ.json",
    ("formulary", "DE", "64004"): "https://api.centene.com/ambetter/reference/drugs-AMB-DE.json",
    ("formulary", "FL", "49004"): "https://api.centene.com/ambetter/reference/drugs-AMB-FL.json",
    ("formulary", "FL", "86382"): "https://api.centene.com/ambetter/reference/drugs-AMB-FL.json",
    ("formulary", "IA", "48286"): "https://api.centene.com/ambetter/reference/drugs-AMB-IA.json",
    ("formulary", "IN", "35065"): "https://api.centene.com/ambetter/reference/drugs-AMB-IN.json",
    ("formulary", "KS", "34368"): "https://api.centene.com/ambetter/reference/drugs-AMB-KS.json",
    ("formulary", "LA", "90787"): "https://api.centene.com/ambetter/reference/drugs-AMB-LA.json",
    ("formulary", "MI", "58594"): "https://api.centene.com/ambetter/reference/drugs-AMB-MI.json",
    ("formulary", "MO", "99723"): "https://api.centene.com/ambetter/reference/drugs-AMB-MO.json",
    ("formulary", "MS", "90714"): "https://api.centene.com/ambetter/reference/drugs-AMB-MS.json",
    ("formulary", "NC", "77264"): "https://api.centene.com/ambetter/reference/drugs-AMB-NC.json",
    ("formulary", "NH", "75841"): "https://api.centene.com/ambetter/reference/drugs-AMB-NH.json",
    ("formulary", "OH", "41047"): "https://api.centene.com/ambetter/reference/drugs-AMB-OH.json",
    ("formulary", "OK", "62505"): "https://api.centene.com/ambetter/reference/drugs-AMB-OK.json",
    ("formulary", "SC", "79222"): "https://api.centene.com/ambetter/reference/drugs-AMB-SC.json",
    ("formulary", "TN", "70111"): "https://api.centene.com/ambetter/reference/drugs-AMB-TN.json",
    ("formulary", "TX", "29418"): "https://api.centene.com/ambetter/reference/drugs-AMB-TX.json",

    ("formulary", "AL", "69461"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCALEX_HIX.json",
    ("formulary", "AZ", "40702"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCAZEX_HIX.json",
    ("formulary", "FL", "68398"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCFLEX_HIX.json",
    ("formulary", "IA", "56610"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCIAEX_HIX.json",
    ("formulary", "IN", "72850"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCINEX_HIX.json",
    ("formulary", "KS", "94968"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCKSEX_HIX.json",
    ("formulary", "LA", "69842"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCLAEX_HIX.json",
    ("formulary", "MI", "71667"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCMIEX_HIX.json",
    ("formulary", "MO", "95426"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCMOEX_HIX.json",
    ("formulary", "MS", "97560"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCMSEX_HIX.json",
    ("formulary", "NC", "54332"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCNCEX_HIX.json",
    ("formulary", "NE", "73102"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCNEEX_HIX.json",
    ("formulary", "OH", "33931"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCOHEX_HIX.json",
    ("formulary", "OK", "45480"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCOKEX_HIX.json",
    ("formulary", "SC", "33764"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCSCEX_HIX.json",
    ("formulary", "TN", "69443"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCTNEX_HIX.json",
    ("formulary", "TX", "40220"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCTXEX_HIX.json",
    ("formulary", "WI", "80180"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCWIEX_HIX.json",
    ("formulary", "WY", "49714"): "https://legacy.providerlookuponline.com/mrf/optumrx/drugs/2877216/JSON_Drugs_UHCWYEX_HIX.json"
}