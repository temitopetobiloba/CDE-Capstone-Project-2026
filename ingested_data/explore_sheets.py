"""Read-only look at the CDEBite Google Sheets: title, tabs, size, header, sample rows."""

from google.oauth2 import service_account
from googleapiclient.discovery import build

from ingested_data.aws_clients import get_secret

SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
SPREADSHEET_IDS = [
    "1e2XiRVJRNc3TL6L2T6Nq8SdoJVf-j5mRwXTWDHYSIsA",
    "18No0kWrF8gstD1WGcb0zwTT4-CR0x8tOb6kmo3y6iL0",
    "1LopQl0XBTDrZCekXMG0141d39EEfM0m62DJ4E4hWCMI",
    "1fPVsjl3U6shaO9uOIy5Bw5h8DqiHyYd9FCV09ZLQCZQ",
]


def sheets_service():
    info = get_secret("google/service_account")
    credentials = service_account.Credentials.from_service_account_info(
        info, scopes=SCOPES
    )
    return build("sheets", "v4", credentials=credentials, cache_discovery=False)


def main() -> None:
    service = sheets_service()
    for spreadsheet_id in SPREADSHEET_IDS:
        meta = (
            service.spreadsheets()
            .get(
                spreadsheetId=spreadsheet_id,
                fields="properties.title,sheets.properties.title",
            )
            .execute()
        )
        print(f"\n=== {meta['properties']['title']}  ({spreadsheet_id})")
        for sheet in meta["sheets"]:
            tab = sheet["properties"]["title"]
            values = (
                service.spreadsheets()
                .values()
                .get(spreadsheetId=spreadsheet_id, range=f"'{tab}'")
                .execute()
                .get("values", [])
            )
            print(f"  tab: {tab!r}  data rows: {max(len(values) - 1, 0)}")
            if values:
                print(f"  header: {values[0]}")
                for row in values[1:4]:
                    print(f"    {row}")


if __name__ == "__main__":
    main()
