# Contributing

Accept the collaborator invitation for the [team repository](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer) before cloning or pushing.

## Get started

```powershell
git clone https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer.git
cd COMP4651-NYC-Taxi-Mobility-Explorer
python scripts/bootstrap_windows.py
.\scripts\taxi.ps1 setup
.\scripts\taxi.ps1 etl -Dataset yellow-2024-01-dev -Fraction 0.033
.\scripts\taxi.ps1 test
.\scripts\taxi.ps1 start
```

Prerequisite: Python 3.13 and Git on Windows. Bootstrap generates each member's own local `.env` password and downloads portable dependencies into the checkout. For Linux/EC2 use [deployment instructions](docs/deployment_ec2.md). Do not copy another member's `.env`, Windows database directory or `.venv` to your machine.

## Work on a branch

```powershell
git switch main
git pull --ff-only origin main
git switch -c feature/short-description
# Make and verify your changes.
git add <specific-files>
git commit -m "Describe the change"
git push -u origin feature/short-description
```

Open a Pull Request into `main` and describe the change, relevant validation and any data/metric differences. Ask a teammate to review before merging. Use a fast-forward pull on `main` and avoid force-pushing shared branches.

## What belongs in Git

- Source code, dependency declarations, configuration examples and documentation.
- Small, reviewed measurement evidence in `docs/evidence/`, with dataset, environment and measurement limits recorded.
- Never credentials, `.env`, raw/processed trip data, database files, portable runtimes, virtual environments, caches or whole log/result directories. These remain inside each member's project checkout and are ignored.

See the [Windows runbook](docs/runbook.md) for the runtime and the [local snapshot](docs/evidence/local-20261114/README.md) for an example of experiment records. Give each new experiment its own directory and identify the environment where it ran.
