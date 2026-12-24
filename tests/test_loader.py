import json
import runpy
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest


@pytest.fixture
def loader(tmp_path, monkeypatch):
    schema = tmp_path / "schema.json"
    schema.write_text(json.dumps([
        ["Código", "codigo", "string"],
        ["Ano", "ano", "int"],
        ["Total", "total", "long"],
        ["Taxa", "taxa", "double"],
    ]), encoding="utf8")
    csv = tmp_path / "dados.csv"
    for key, value in {
        "LOADER_SCHEMA_FILE": str(schema),
        "LOADER_ZIP_PATH": str(csv),
        "LOADER_TABLE": "teste.local",
        "LOADER_ARCHIVE_ONLY": "false",
        "LOADER_MAX_ROWS": "0",
        "LOADER_CSV_ENCODING": "utf-8",
        "LOADER_CSV_SEP": ";",
        "S3_ACCESS_KEY": "teste",
        "S3_SECRET_KEY": "teste",
    }.items():
        monkeypatch.setenv(key, value)

    module = runpy.run_path(str(Path(__file__).parents[1] / "loader/carga_lote.py"))
    table = Mock()
    module["main"].__globals__.update(
        arquivar_raw=Mock(), load_catalog=Mock(), garantir_tabela=Mock(return_value=table)
    )
    return module, csv, table


def test_schema(loader):
    module, _, _ = loader
    schema = module["montar_schema_iceberg"]()
    assert [(f.name, str(f.field_type)) for f in schema.fields] == [
        ("codigo", "string"), ("ano", "int"), ("total", "long"),
        ("taxa", "double"), ("dt_ingestao", "timestamp"), ("dt_particao", "string")
    ]


def test_conversao_e_nulos(loader):
    module, csv, table = loader
    csv.write_text("Ano;Total;Taxa;Código;Extra\n2026;5000000000;1,25;007;x\n;;;;x\n",
                   encoding="utf8")
    module["main"]()
    table.append.assert_called_once()
    batch = table.append.call_args.args[0].select(["codigo", "ano", "total", "taxa"])
    assert batch.schema.types == [pa.string(), pa.int32(), pa.int64(), pa.float64()]
    assert batch.to_pydict() == {
        "codigo": ["007", None], "ano": [2026, None],
        "total": [5000000000, None], "taxa": [1.25, None],
    }


def test_coluna_ausente(loader):
    module, csv, table = loader
    csv.write_text("Código;Ano;Total\n001;2026;1\n", encoding="utf8")
    with pytest.raises(ValueError, match="Taxa"):
        module["main"]()
    table.append.assert_not_called()
