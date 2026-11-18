from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from .config import schedule_times


def next_slot(current: datetime, timezone_name: str, schedule: str) -> datetime:
    """следующий будущий слот; результат всегда отображается по москве."""
    zone = ZoneInfo(timezone_name)
    local = current.astimezone(zone)
    options = []
    for days in (0, 1, 2):
        date = (local + timedelta(days=days)).date()
        for value in schedule_times(schedule):
            h, m = map(int, value.split(":"))
            candidate = datetime(date.year, date.month, date.day, h, m, tzinfo=zone).astimezone(UTC)
            if candidate > current:
                options.append(candidate)
    return min(options).astimezone(ZoneInfo("Europe/Moscow"))


def next_check(settings, current):
    if settings["paused"]:
        return "на паузе"
    if settings["access"] not in {"connected", "ok"}:
        return "после подключения gmail"
    return next_slot(current, settings["timezone"], settings["schedule"]).strftime("%d.%m.%Y %H:%M мск")


def daytime(current, timezone_name, schedule):
    local = current.astimezone(ZoneInfo(timezone_name))
    times = schedule_times(schedule)
    start = datetime.combine(local.date(), datetime.strptime(times[0], "%H:%M").time(), local.tzinfo)
    end = datetime.combine(local.date(), datetime.strptime(times[-1], "%H:%M").time(), local.tzinfo)
    return start <= local < end


def scheduling_window(current, timezone_name, schedule):
    # The last slot is included for its first minute; late restarts wait until morning.
    local = current.astimezone(ZoneInfo(timezone_name))
    last = schedule_times(schedule)[-1]
    return daytime(current, timezone_name, schedule) or local.strftime("%H:%M") == last
