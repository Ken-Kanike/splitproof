# Status

Working and tested: consensus core, storage, simulator, checker, injected bugs,
live page, server, `splitctl` and the local cluster script.

Still to do:

- [ ] `docs/OPERATIONS.md`: flags, API reference, metrics, recovery steps
- [ ] Benchmark numbers in the README (`scripts/bench.sh`)
- [ ] Build and run the Docker image. So far only `docker compose config` was checked
- [ ] Follow the quick start from a fresh clone
- [ ] Run `scripts/check_page.py` again on the final code
- [ ] Publish the live page: make the repository public and set Settings > Pages >
      Source to "GitHub Actions", or put `web/` on another host. Until then the
      demo link in the README does not work
- [ ] Interview guide (private, never committed here)
