from datetime import UTC, datetime
from unittest import mock
from zoneinfo import ZoneInfo

from django.test import override_settings
from django.utils import timezone

from scheduler.models import TaskType
from scheduler.models.task import get_next_cron_time
from scheduler.tests.testtools import SchedulerBaseCase, task_factory

NEW_YORK = "America/New_York"


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


class CronTimeZonesTestCase(SchedulerBaseCase):
    def _freeze(self, now: datetime):
        return mock.patch("scheduler.models.task.utils.utcnow", return_value=now)

    def _next(self, cron_string: str, now: datetime) -> datetime:
        """Returns the next run in UTC, whatever `USE_TZ` is."""
        with self._freeze(now):
            return get_next_cron_time(cron_string).astimezone(UTC)

    def _runs(self, cron_string: str, start: datetime, count: int) -> list[str]:
        """Returns the local times, with their UTC offset, of the next runs, each calculated once the last one is due."""
        runs = []
        now = start
        for _ in range(count):
            now = self._next(cron_string, now)
            runs.append(now.astimezone(timezone.get_default_timezone()).strftime("%d %H:%M %z"))
        return runs


class TestCronTimeZone(CronTimeZonesTestCase):
    def test_use_tz_and_time_zone(self):
        now = utc(2026, 7, 1, 12)
        for use_tz in (True, False):
            for time_zone, expected in (("UTC", utc(2026, 7, 2, 9)), (NEW_YORK, utc(2026, 7, 1, 13))):
                with (
                    self.subTest(use_tz=use_tz, time_zone=time_zone),
                    override_settings(USE_TZ=use_tz, TIME_ZONE=time_zone),
                    self._freeze(now),
                ):
                    result = get_next_cron_time("0 9 * * *")
                    self.assertEqual(use_tz, timezone.is_aware(result))
                    self.assertEqual(expected, result.astimezone(UTC))
                    if use_tz:
                        self.assertEqual(UTC, result.tzinfo)
                    else:
                        self.assertEqual(9, result.hour)

    def test_job_is_scheduled_at_the_local_time(self):
        for use_tz in (True, False):
            with (
                self.subTest(use_tz=use_tz),
                override_settings(USE_TZ=use_tz, TIME_ZONE=NEW_YORK),
                self._freeze(utc(2027, 1, 15, 12)),
            ):
                task = task_factory(TaskType.CRON, cron_string="0 9 * * *")
                queue = task.rqueue
                scheduled = queue.scheduled_job_registry.get_scheduled_time(queue.connection, task.job_name)
                self.assertEqual(utc(2027, 1, 15, 14), scheduled)

    @override_settings(USE_TZ=True, TIME_ZONE=NEW_YORK)
    def test_activated_time_zone_does_not_matter(self):
        with timezone.override(ZoneInfo("Asia/Tokyo")):
            self.assertEqual(utc(2026, 7, 1, 13), self._next("0 9 * * *", utc(2026, 7, 1, 12)))

    def test_help_text(self):
        from scheduler.models import Task

        help_text = str(Task._meta.get_field("cron_string").help_text)
        self.assertIn("TIME_ZONE", help_text)
        self.assertNotIn("UTC", help_text)


class TestClockChanges(CronTimeZonesTestCase):
    def assertRuns(self, expected: list[str], cron_string: str, start: datetime, time_zone: str = NEW_YORK) -> None:
        for use_tz in (True, False):
            with self.subTest(use_tz=use_tz), override_settings(USE_TZ=use_tz, TIME_ZONE=time_zone):
                self.assertEqual(expected, self._runs(cron_string, start, len(expected)))

    def test_daily__outside_of_the_change(self):
        self.assertRuns(["07 09:00 -0500", "08 09:00 -0400", "09 09:00 -0400"], "0 9 * * *", utc(2026, 3, 7, 12))
        self.assertRuns(["31 09:00 -0400", "01 09:00 -0500", "02 09:00 -0500"], "0 9 * * *", utc(2026, 10, 31, 12))

    def test_daily__at_a_time_that_does_not_exist(self):
        self.assertRuns(["08 03:00 -0400", "09 02:30 -0400"], "30 2 * * *", utc(2026, 3, 7, 12))

    def test_daily__at_a_time_that_happens_twice(self):
        self.assertRuns(["01 01:30 -0400", "02 01:30 -0500"], "30 1 * * *", utc(2026, 10, 31, 12))

    def test_daily__rescheduled_during_the_repeated_hour(self):
        self.assertRuns(["02 01:30 -0500"], "30 1 * * *", utc(2026, 11, 1, 6, 10))

    def test_hour_range__skips_only_the_repeated_hour(self):
        expected = ["01 01:00 -0400", "01 01:30 -0400", "01 02:00 -0500", "01 02:30 -0500"]
        self.assertRuns(expected, "*/30 1-3 * * *", utc(2026, 11, 1, 4, 30))

    def test_hourly__every_real_hour(self):
        expected = ["01 01:00 -0400", "01 01:00 -0500", "01 02:00 -0500"]
        for cron_string in ("0 * * * *", "0 */1 * * *", "@hourly"):
            self.assertRuns(expected, cron_string, utc(2026, 11, 1, 4, 30))

    def test_half_hour_change(self):
        lord_howe = "Australia/Lord_Howe"  # goes back from 02:00 to 01:30 on 2026-04-05
        self.assertRuns(["05 01:45 +1100", "06 01:45 +1030"], "45 1 * * *", utc(2026, 4, 4, 0), lord_howe)
        self.assertRuns(["05 01:45 +1100", "05 01:45 +1030"], "45 * * * *", utc(2026, 4, 4, 14), lord_howe)

    def test_half_hour_offset_without_daylight_saving(self):
        self.assertRuns(["01 09:00 +0530", "02 09:00 +0530"], "0 9 * * *", utc(2026, 11, 1, 0), "Asia/Kolkata")
