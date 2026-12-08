from datetime import date, timedelta

FIRST_DAY = date(2019, 2, 1)
LAST_DAY = date(2025, 12, 31)
REFERENCE_YEAR = 2025
ZONE = 186
AI_MODEL = "system.ai.gpt-oss-20b"
TEST_MONTH = "2023-03"

EXCLUDED_REFERENCE_DAYS = (
    [date(2025, 1, 1), date(2025, 1, 20), date(2025, 2, 17), date(2025, 5, 26), date(2025, 7, 4), date(2025, 9, 1)]
    + [date(2025, 11, 26), date(2025, 11, 27), date(2025, 11, 30)]
    + [date(2025, 12, 24) + timedelta(days=i) for i in range(8)]
    + [date(2025, 5, 16) + timedelta(days=i) for i in range(4)]
)

N_DAYS = (LAST_DAY - FIRST_DAY).days + 1
N_TEST_DAYS = (date(REFERENCE_YEAR, 1, 1) - FIRST_DAY).days
N_MONTHS = (LAST_DAY.year - FIRST_DAY.year) * 12 + LAST_DAY.month - FIRST_DAY.month + 1

def season_start(day):
    return day.year if day.month >= 9 else day.year - 1

SEASON_START_YEARS = list(range(season_start(FIRST_DAY), season_start(LAST_DAY) + 1))
TOURNAMENT_YEARS = [
    year for year in range(FIRST_DAY.year, LAST_DAY.year + 1)
    if date(year, 3, 1) <= LAST_DAY and date(year, 4, 30) >= FIRST_DAY
]
