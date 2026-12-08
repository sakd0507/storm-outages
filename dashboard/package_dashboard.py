"""Build a portable demo ZIP from an explicit allowlist and a validated export."""
import argparse
from pathlib import Path
import json
import zipfile
from logic import data_directory, file_sha256, load_export

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent


SOURCE_FILES = [
    'app.py', 'logic.py', 'scaling.py', 'requirements.txt', 'requirements-lock.txt',
    'README.md', 'DATA_FORMAT.md', 'test_dashboard.py', 'test_dashboard_unit.py',
    'export_predictions.py', 'package_dashboard.py',
]


def build_package(data, destination):
    """Never modify input data, overwrite an archive, or include unlisted files."""
    data = data_directory(data)
    destination = Path(destination).expanduser().resolve()
    if destination.is_relative_to(data):
        raise ValueError('The output ZIP must be outside the input data directory.')
    if destination.suffix.lower() != '.zip':
        raise ValueError('Choose an output filename ending in .zip.')
    frame, _ = load_export(data)
    manifest = json.loads((data / 'manifest.json').read_text(encoding='utf-8'))
    manifest['data_sha256'] = file_sha256(data / 'predictions.parquet')
    files = [ROOT / name for name in SOURCE_FILES]
    files += [REPO / name for name in ['start_dashboard.cmd', 'install_dashboard.cmd', '.streamlit/config.toml']]
    for path in files:
        if not path.is_file():
            raise FileNotFoundError(f'Package source file is missing: {path.name}')
    destination.parent.mkdir(parents=True, exist_ok=True)
    prefix = 'Storm_Impact_Dashboard/'
    with zipfile.ZipFile(destination, 'x', compression=zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            archive.write(path, prefix + path.relative_to(REPO).as_posix())
        archive.write(data / 'predictions.parquet', prefix + 'dashboard/data/predictions.parquet')
        archive.writestr(prefix + 'dashboard/data/manifest.json', json.dumps(manifest, indent=2))
        # Include only known result tables, never arbitrary files in data/.
        for task in ('task_a_no_episode', 'task_b_no_episode'):
            for name in ('metrics.csv', 'importance.csv', 'per_year.csv', 'timings.csv'):
                path = data / 'source_metrics' / task / name
                if path.is_file():
                    archive.write(path, prefix + 'dashboard/data/' + path.relative_to(data).as_posix())
    with zipfile.ZipFile(destination) as archive:
        if archive.testzip() is not None:
            raise ValueError('ZIP integrity check failed.')
    return len(frame), destination


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=data_directory(), help='Directory containing the two export files.')
    parser.add_argument('--output', type=Path, default=REPO / 'outputs' / 'Storm_Impact_Dashboard.zip', help='New ZIP filename; existing files are not overwritten.')
    args = parser.parse_args(argv)
    try:
        count, destination = build_package(args.data_dir, args.output)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f'Packaging failed: {exc}\n')
    print(f'PACKAGED {count:,} test cases; {destination.stat().st_size:,} bytes; {destination}')


if __name__ == '__main__':
    main()
