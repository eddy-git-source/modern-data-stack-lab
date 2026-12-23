"""Day-offset helpers: business days are integers counted from START_DATE."""

from datetime import date, timedelta

import numpy as np
import numpy.typing as npt

from datalab_datagen.profiles import START_DATE

START_DAY = np.datetime64(START_DATE.isoformat(), "D")


def days_to_str(days: npt.NDArray[np.int64]) -> list[str]:
    return np.datetime_as_string(START_DAY + days.astype("timedelta64[D]"), unit="D").tolist()  # type: ignore[no-any-return]


def day_to_date(day: int) -> date:
    return START_DATE + timedelta(days=day)


def date_to_day(value: date) -> int:
    return (value - START_DATE).days
