# Changelog

## [0.2.2] - 2026-12-18

### Security

- Updated the Go toolchain to 1.27.5 and the minimum Go version to 1.26.12.
  Rebuild or replace `gobeat` to pick up the `net/http` fixes for
  [GO-2026-7049](https://pkg.go.dev/vuln/GO-2026-7049),
  [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) and
  [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052).
- Updated the Python package and test requirements to include the
  [December Django security fixes](https://www.djangoproject.com/weblog/2026/dec/02/security-releases/).
  If you pin Django, use at least 5.2.20, 6.0.11 or 6.1.4 within your series.

## [0.2.1] - 2026-11-25

- Fixed startup and scheduling on PostgreSQL when Django uses `USE_TZ=False`
  with `timestamp with time zone` columns. `gobeat_sync` records the database
  connection time zone so the scheduler can interpret timestamps as Django does.

## [0.2.0] - 2026-11-20

- Added Redis Sentinel broker support. The scheduler discovers the primary
  from `sentinel://` URLs and reconnects after failover.

## [0.1.0] - 2026-11-20

- Released the Go scheduler and the `django-gobeat` companion app. Jobs can
  come from `cron.py` or `django-celery-beat` and run through Redis or RabbitMQ.

[0.2.2]: https://github.com/bapp-open/django-celery-beat-go/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/bapp-open/django-celery-beat-go/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/bapp-open/django-celery-beat-go/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bapp-open/django-celery-beat-go/releases/tag/v0.1.0
