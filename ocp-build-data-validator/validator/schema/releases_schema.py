import importlib.resources as importlib_resources
import json

from artcommonlib.overlay_assemblies import overlay_chain
from jsonschema import RefResolver, ValidationError
from jsonschema.validators import validator_for
from schema import SchemaError


def _demerge(data):
    # recursively turn dict meta-attrs ("!?-") that are merged for inheritance into regular attrs just for schema validation
    if type(data) in [bool, int, float, str, bytes, type(None)]:
        return data

    if type(data) is list:
        return [_demerge(item) for item in data]

    if type(data) is dict:
        new_data = {}
        for name, value in data.items():
            if name[-1] in ("!", "?", "-"):
                merged_name = name[:-1]
                if merged_name in data:
                    raise SchemaError(f"Cannot specify '{name}' and '{merged_name}' attrs in same dict")
                name = merged_name

            new_data[name] = _demerge(value)

        return new_data

    raise TypeError(f"Unexpected value type: {type(data)}: {data}")


def validate(_, data):
    for assembly_name, assembly in data.get('releases', {}).items():
        if "group!" in assembly.get('assembly', {}).keys():
            return f"Found forbidden key 'group!' in release '{assembly_name}'"
        definition = assembly.get('assembly', {})
        if any(key.rstrip('!?-') == 'type' and value == 'overlay' for key, value in definition.items()):
            if any(key.rstrip('!?-') != key for key in definition):
                return f'{assembly_name}: unsupported overlay assembly fields'

    # Load Json schemas
    path = importlib_resources.files("validator") / "json_schemas"
    schemas = {source.name: json.load(open(source)) for source in path.iterdir() if source.name.endswith(".json")}
    schema_store = {schema.get("$id", filename): schema for filename, schema in schemas.items()}
    schema = schema_store["releases.schema.json"]
    resolver = RefResolver.from_schema(schema, store=schema_store)
    validator = validator_for(schema)(schema, resolver=resolver)
    demerged_data = _demerge(data)
    # Validate with JSON schemas
    try:
        validator.validate(demerged_data)
    except ValidationError:
        errors = validator.iter_errors(demerged_data)
        return '\n'.join([f"{e.json_path}: {e.message}" for e in errors])

    try:
        for name, entry in demerged_data.get('releases', {}).items():
            definition = entry.get('assembly', {})
            if definition.get('type') == 'overlay':
                overlay_chain(data, name)
            else:
                parent = definition.get('basis', {}).get('assembly')
                parent_type = demerged_data.get('releases', {}).get(parent, {}).get('assembly', {}).get('type')
                if parent_type == 'overlay':
                    raise ValueError(f'{name}: a non-overlay assembly cannot directly inherit an overlay')
    except ValueError as error:
        return str(error)
