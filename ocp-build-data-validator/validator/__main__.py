import argparse
import atexit
import os
import sys
from multiprocessing import Pool, cpu_count
from pathlib import Path

from . import checks, exceptions, format, github, global_session, releases, schema, support


def validate_image_components(images_dir):
    """Check all neighboring images even when only one file was selected."""
    directory = Path(images_dir)
    images = {
        path.stem: checks.load_mapping(path)
        for path in sorted(directory.iterdir())
        if path.is_file() and path.suffix in {'.yml', '.yaml'}
    }
    group_file = directory.parent / 'group.yml'
    group = checks.load_mapping(group_file) if group_file.is_file() else {}
    return checks.validate_component_names(images, variables=group.get('vars', {}))


def validate(file, schema_only, images_dir):
    if not os.path.exists(file):
        support.fail_validation(f"File not found: {file}", None)

    (parsed, err) = format.validate(open(file).read())
    if err:
        msg = '{} is not a valid YAML\nReturned error: {}'.format(file, err)
        support.fail_validation(msg, parsed)

    if support.is_disabled(parsed):
        print('Skipping validation of disabled {}'.format(file))
        return

    err = schema.validate(file, parsed, images_dir)
    if err:
        msg = 'Schema mismatch: {}\nReturned error: {}'.format(file, err)
        support.fail_validation(msg, parsed)

    if support.get_artifact_type(file) not in ['image', 'binary', 'rpm', 'releases', 'group']:
        print(f'✅ Validated {file}')
        return

    if schema_only:
        print(f'✅ Validated {file}')
        return

    if support.get_artifact_type(file) == 'group':
        # group.yml schema validation is already done above
        print(f'✅ Validated {file}')
        return

    if support.get_artifact_type(file) == 'releases':
        err = releases.validate(parsed, group_config=support.load_group_config_for(file))
        if err:
            msg = "releases.yml validation failed\nReturned error: {}".format(err)
            support.fail_validation(msg, parsed)
        print(f'✅ Validated {file}')
        return

    group_cfg = support.load_group_config_for(file)

    (url, err) = github.validate(parsed, group_cfg)
    if err:
        msg = ('GitHub validation failed for {} ({})\nReturned error: {}').format(file, url, err)
        support.fail_validation(msg, parsed)

    print(f'✅ Validated {file}')


def main():
    parser = argparse.ArgumentParser(description='Validation of ocp-build-data Image, RPM & Binary declarations')
    parser.add_argument('files', metavar='FILE', type=str, nargs='+', help='Files to be validated')
    parser.add_argument(
        '-s',
        '--single-thread',
        dest='single_thread',
        default=False,
        action='store_true',
        help='Run in single thread, so code.interact() works',
    )
    parser.add_argument(
        '--schema-only', dest='schema_only', default=False, action='store_true', help='Only run schema validations'
    )
    parser.add_argument(
        '--images-dir',
        dest='images_dir',
        default=None,
        help='Path to the ocp-build-data images directory',
    )
    args = parser.parse_args()

    if not args.images_dir:
        # If --images-dir is not provided, try to guess it from the first file path.
        # This is useful when running validate-ocp-build-data from ocp-build-data repo.
        first_file = os.path.abspath(args.files[0])
        if '/images/' in first_file:
            args.images_dir = os.path.join(first_file.split('/images/')[0], 'images')
        elif '/binaries/' in first_file:
            args.images_dir = os.path.join(first_file.split('/binaries/')[0], 'images')

    print(f"Validating {len(args.files)} file(s)...")
    if args.images_dir:
        errors, warnings = validate_image_components(args.images_dir)
        for warning in warnings:
            print(f'WARNING: {warning}', file=sys.stderr)
        if errors:
            for error in errors:
                print(error, file=sys.stderr)
            raise SystemExit(1)
    if args.single_thread:
        for f in args.files:
            validate(f, args.schema_only, args.images_dir)
    else:
        try:
            rc = 0
            pool = Pool(min(cpu_count(), len(args.files)), initializer=global_session.set_global_session)
            atexit.register(pool.close)
            pool.starmap(validate, [(f, args.schema_only, args.images_dir) for f in args.files])
        except exceptions.ValidationFailedWIP as e:
            print(str(e), file=sys.stderr)
        except (exceptions.ValidationFailed, Exception) as e:
            print(str(e), file=sys.stderr)
            rc = 1

        finally:
            exit(rc)


if __name__ == "__main__":
    main()
