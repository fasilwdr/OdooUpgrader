

# OdooUpgrader
[![GitHub Release](https://img.shields.io/github/release/fasilwdr/OdooUpgrader.svg)]()
[![Tests](https://github.com/fasilwdr/OdooUpgrader/actions/workflows/tests.yml/badge.svg)](https://github.com/fasilwdr/OdooUpgrader/actions/workflows/tests.yml)
[![Upgrade tests](https://github.com/fasilwdr/OdooUpgrader/actions/workflows/integration.yml/badge.svg)](https://github.com/fasilwdr/OdooUpgrader/actions/workflows/integration.yml)
[![Python Version](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/)
[![Docker](https://img.shields.io/badge/docker-required-blue.svg)](https://www.docker.com/)
[![Downloads](https://static.pepy.tech/badge/odooupgrader)](https://pepy.tech/project/odooupgrader)


Professional command-line tool for automating Odoo database upgrades using [OCA's OpenUpgrade](https://github.com/OCA/OpenUpgrade) framework. Seamlessly upgrade your Odoo databases from version 13.0 through 20.0 with a single command.

## ✨ Features

- **🚀 Automated Incremental Upgrades**: Automatically handles multi-step upgrades
- **📦 Multiple Source Formats**: Supports `.zip`, `.dump`, `.sql` and `.sql.gz` database files
- **🌐 Remote Downloads**: Download databases directly from URLs
- **🔌 Custom Addons Support**: Include custom Odoo modules during the upgrade process
- **🐳 Docker-Based**: Uses containerized environments for safe, isolated upgrades
- **📊 Rich CLI Output**: Beautiful progress bars and status indicators using Rich library
- **📝 Detailed Logging**: Optional verbose mode and log file support
- **💾 Checkpoints**: Optionally keep a package of every intermediate version, to resume from
- **🧪 Neutralization**: Optionally produce a safe test copy (no emails, crons or payments)
- **📋 Report**: `report.json` with the duration, errors and leftover modules of every step
- **✅ Validation**: Pre-flight checks for source accessibility and Docker availability

## 📋 Requirements

- **Python**: 3.9 or higher
- **Docker**: Docker Engine or Docker Desktop
- **Operating System**: Linux, macOS, or Windows (with WSL2 for best results)
- **Disk Space**: Minimum 5GB free space for Docker volumes and temporary files

## 🚀 Installation

### Using pip (Recommended)

```bash
pip install odooupgrader
```

### From Source

```bash
git clone https://github.com/fasilwdr/OdooUpgrader.git
cd OdooUpgrader
pip install -e .
```

## 📖 Usage

### Basic Usage

Upgrade a local database file to version 16.0:

```bash
odooupgrader --source /path/to/database.zip --version 16.0
```

### Download and Upgrade from URL

```bash
odooupgrader --source https://example.com/database.dump --version 17.0
```

### Upgrade with Custom Addons

Include custom addons from a local directory:

```bash
odooupgrader --source /path/to/database.zip --version 16.0 --extra-addons /path/to/custom_addons
```

Include custom addons from a local ZIP file:

```bash
odooupgrader --source /path/to/database.zip --version 16.0 --extra-addons /path/to/addons.zip
```

Include custom addons from a remote ZIP URL:

```bash
odooupgrader --source /path/to/database.zip --version 16.0 --extra-addons https://example.com/custom_addons.zip
```

### Keep Intermediate Versions and Resume

```bash
odooupgrader --source /path/to/database.zip --version 19.0 --checkpoints
# The step to 18.0 failed? Fix the cause and continue from the last good version:
odooupgrader --source output/checkpoint-17.0.zip --version 19.0 --output-dir output2
```

### Create a Safe Test Copy

```bash
odooupgrader --source /path/to/database.zip --version 18.0 --neutralize
```

### Specify PostgreSQL Version

By default the version is chosen from the target version and the source dump.

```bash
odooupgrader --source /path/to/database.zip --version 16.0 --postgres-version 15
```

### Enable Verbose Logging

```bash
odooupgrader --source /path/to/database.zip --version 18.0 --verbose
```

### Save Logs to File

```bash
odooupgrader --source /path/to/database.zip --version 15.0 --log-file upgrade.log
```

### Complete Example with All Options

```bash
odooupgrader \
  --source https://example.com/database.dump \
  --version 17.0 \
  --extra-addons https://example.com/custom_modules.zip \
  --postgres-version 15 \
  --verbose \
  --log-file upgrade.log
```

## 🎯 Command-Line Options

| Option | Required | Description |
|--------|----------|-------------|
| `--source` | ✅ | Database to upgrade: path or URL of a `.zip`, `.dump`, `.sql` or `.sql.gz` file |
| `--version` | ✅ | Target Odoo version (14.0, 15.0, 16.0, 17.0, 18.0, 19.0, 20.0) |
| `--extra-addons` | ❌ | Custom addons location: local folder, local `.zip` file, or URL to `.zip` file |
| `--output-dir` | ❌ | Where to write the results (default: `output`) |
| `--postgres-version` | ❌ | PostgreSQL version for the database container (default: chosen automatically) |
| `--checkpoints` | ❌ | Save a package after each intermediate version |
| `--neutralize` | ❌ | Neutralize the result for testing (target 16.0 or later) |
| `--verbose` | ❌ | Show the Docker and Odoo output |
| `--log-file` | ❌ | Path to save detailed log file |
| `--tool-version` | ❌ | Show the version of OdooUpgrader |

The exit code is `0` on success, `1` when the upgrade failed and `130` when it was cancelled.

## 📄 How It Works

1. **Validation**: Checks if source file/URL is accessible and Docker is available
2. **Environment Setup**: Creates necessary directories and PostgreSQL container
3. **Source Processing**: Downloads (if URL) and extracts the database
4. **Addons Processing**: Downloads and extracts custom addons (if provided)
5. **Database Restoration**: Restores database and filestore to PostgreSQL
6. **Version Detection**: Determines current database version
7. **Incremental Upgrades**: Runs OpenUpgrade for each version step, with custom addons in the last one
8. **Package Creation**: Creates final `.zip` with upgraded database and filestore

## 📁 Output Structure

After successful upgrade, you'll find in the `output` directory:

```
output/
├── upgraded.zip          # Final packaged database (ready to restore)
├── checkpoint-17.0.zip   # One per intermediate version, with --checkpoints
├── report.json           # Outcome, duration, errors and leftover modules per step
└── odoo.log              # Odoo logs of all steps
```

## 🏗 Architecture

```mermaid
graph TD
    A[Input Source] --> B{File Type?}
    B -->|ZIP| C[Extract ZIP]
    B -->|DUMP| D[Copy DUMP]
    C --> E[Database Container]
    D --> E
    E --> F[Restore Database]
    F --> G[Get Current Version]
    G --> H{Current < Target?}
    H -->|Yes| I[Build Upgrade Container]
    I --> J{Extra Addons ?}
    J -->|Yes| K[Mount Custom Addons]
    J -->|No| L[Run OpenUpgrade]
    K --> L
    L --> M[Update Database]
    M --> N[Get New Version]
    N --> H
    H -->|No| O[Create Final Package]
    O --> P[Cleanup]
```

## 🔧 Custom Addons

The `--extra-addons` option allows you to include custom Odoo modules during the upgrade process. This is essential when your database uses custom addons that need to be available during migration.

### Supported Formats

- **Local Directory**: `--extra-addons /path/to/custom_addons`
- **Local ZIP File**: `--extra-addons /path/to/addons.zip`
- **Remote ZIP URL**: `--extra-addons https://example.com/custom_modules.zip`

### Directory Structure

```
custom_addons/
├── requirements.txt       # Optional: Python dependencies for your addons
├── module_1/
│   ├── __init__.py
│   └── __manifest__.py
├── module_2/
│   ├── __init__.py
│   └── __manifest__.py
```

**Note**: If your custom addons require additional Python packages, include a `requirements.txt` file in the root directory. Dependencies will be automatically installed during the upgrade process.

## 📚 Supported Versions

| Source | Target | Status |
|--------|--------|--------|
| 13.0 - 18.0 | 14.0 - 19.0 | ✅ Supported |
| 13.0 - 19.0 | 20.0 | 🧪 Experimental |

What gets migrated is determined by the [OCA OpenUpgrade project](https://github.com/OCA/OpenUpgrade), which maintains the migration scripts for each Odoo version.

**Odoo 20.0**: OpenUpgrade's 20.0 branch is still in development. As of December 2026 it has no migration scripts, not even for the `base` module, so no database can be upgraded to 20.0 yet. The tool checks this first and stops with a clear message; it will start working as soon as the `base` scripts are published, without an update of the tool. Until OpenUpgrade declares 20.0 complete, do not use the result in production.

**Before 13.0**: OpenUpgrade releases up to 13.0 are complete Odoo forks that work differently and are not supported by this tool.

## 🤝 Contributing

Contributions are welcome!

```bash
pip install -e ".[dev]"
pytest                      # unit tests, no Docker needed
black src tests && mypy src
```

The upgrade tests need Docker and bash. They generate their own source database:

```bash
bash tests/integration/make_fixture.sh 18.0 zip source.zip
odooupgrader --source source.zip --version 19.0
bash tests/integration/verify_package.sh output 19.0 zip
```

## 🔒 Security Considerations

- Database credentials are hardcoded for the temporary Docker container
- The PostgreSQL container is on an isolated Docker network
- No ports are exposed to the host machine
- Containers are automatically cleaned up after upgrade
- Credentials and query strings of source URLs are kept out of logs and reports
- Consider using this tool in isolated environments for production databases

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- [OCA (Odoo Community Association)](https://odoo-community.org/) for the OpenUpgrade framework
- [OpenUpgrade Project](https://github.com/OCA/OpenUpgrade) for migration scripts

## 📞 Support

- **Issues**: [GitHub Issues](https://github.com/fasilwdr/OdooUpgrader/issues)
- **Email**: fasilwdr@hotmail.com

## 📈 Changelog

### Version 0.4.1

- 🔧 Maintenance release; the tool itself is unchanged from 0.4.0
- ✅ The Odoo 20.0 integration test no longer fails while OpenUpgrade has not published its upgrade scripts

### Version 0.4.0

- 🧪 Added experimental support for Odoo 20.0, usable once OpenUpgrade publishes its scripts (see [Supported Versions](#-supported-versions))
- ✅ Added support for Python 3.14
- ✨ Added `--output-dir`, `--checkpoints`, `--neutralize` and `report.json`
- ✨ `.sql` and `.sql.gz` sources; files are recognised by content instead of extension
- 🐘 PostgreSQL version chosen automatically (at least 14, and 16 for Odoo 20.0)
- ⚡ Less copying of the database, parallel restore, and PostgreSQL tuned for a throwaway copy
- 🐳 Docker Compose is no longer needed, and several upgrades can run at the same time
- 🐛 A failed upgrade now ends with a non-zero exit code
- 🐛 A `source` or `output` folder in the current directory is no longer deleted
- 🐛 Fixed `--extra-addons` with Odoo 18.0 and later
- 🐛 An incomplete restore is now an error instead of being ignored
- 🐛 OpenUpgrade is no longer taken from an outdated Docker cache
- 🐛 Fixed upgrades through 18.0, whose scripts need a newer openupgradelib than the one on PyPI
- ⚠️ Targets before 14.0 are no longer offered, see [Supported Versions](#-supported-versions)
- ⚠️ A database that is already at or above the target version is now an error

### Version 0.3.0

- ✅ Added support for Odoo 19.0

### Version 0.2.0

- ✨ Added custom addons support via `--extra-addons` option
- 📦 Support for local directories, local ZIP files, and remote ZIP URLs
- 🔌 Automatic addon mounting during upgrade process
- 🎯 Enhanced upgrade workflow with custom module integration

### Version 0.1.0 (Initial Release)

- ✨ Initial release with core upgrade functionality
- ✅ Support for Odoo versions 10.0 through 18.0
- 🐳 Docker-based isolated upgrade environment
- 📊 Rich CLI output with progress indicators
- 🌐 URL download support for remote databases
- 📦 Automatic packaging of upgraded databases

---

**Made with ❤️ by Fasil | Powered by OpenUpgrade**

⭐ If you find this tool helpful, please star the repository!
