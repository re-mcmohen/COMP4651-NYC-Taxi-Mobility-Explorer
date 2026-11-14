# Team collaboration

Repository: [COMP4651-NYC-Taxi-Mobility-Explorer](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer). This is a private repository owned by `re-mcmohen`. Members need to accept a collaborator invitation before cloning or pushing. Sharing the repository URL alone does not grant access.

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

Open a Pull Request into `main` and describe the change, relevant validation and any data/metric differences. Ask a teammate to review before merging. This is the recommended team workflow; branch protection has not been enabled. Avoid force-pushing shared branches.

## What belongs in Git

- Source code, dependency declarations, configuration examples and documentation.
- Small, reviewed measurement evidence in `docs/evidence/`, with dataset, environment and measurement limits recorded.
- Never credentials, `.env`, raw/processed trip data, database files, portable runtimes, virtual environments, caches or whole log/result directories. These remain inside each member's project checkout and are ignored.

The first measured local evidence is [here](docs/evidence/local-20261114/README.md). Full runtime instructions and file locations are in [the runbook](docs/runbook.md). Record new experiments separately; do not overwrite historical evidence or describe local execution as an EC2/multi-host result.
