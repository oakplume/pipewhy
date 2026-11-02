"""Render selected explicit lineage; never traverse an original graph."""

import base64
import json

from pipewhy.export.json import json_result
from pipewhy.export.labels import display_label
from pipewhy.lineage.graph import Relation
from pipewhy.model.tables import NULL_ID
from pipewhy.query import LineagePage


def _quote(value):
    return json.dumps(value, ensure_ascii=False)


def _attributes(values):
    return ",".join(
        name + "=" + _quote(value) for name, value in sorted(values.items())
    )


def _node(identifier):
    return _quote(f"artifact_{identifier}")


def dot_result(page: LineagePage) -> str:
    """Preserve parallel edges, missing names and qualified partial edge pages."""
    if type(page) is not LineagePage:
        raise TypeError("DOT export requires a selected LineagePage")
    # Custom DOT attributes do not share label escape processing. Base64 keeps the
    # complete JSON metadata exact across both lexical and layout escape layers.
    metadata = base64.b64encode(json_result(page).encode("utf-8")).decode("ascii")
    summary = (
        f"Captured lineage: {page.availability}/{page.reason}; graph={page.graph.coverage}; "
        f"source={display_label(page.graph.source_namespace)}; scope={display_label(page.graph.scope)}; "
        f"edges={page.returned_count}/{page.total_count}; start={page.start}; "
        f"more={page.truncated}; nodes={len(page.node_ids)}/{page.total_node_count}; "
        f"names={page.name_availability}; evidence={page.evidence_availability}"
    )
    graph_attributes = _attributes(
        {
            "charset": "UTF-8",
            "label": summary,
            "pipewhy_query_id": page.query_id,
            "pipewhy_metadata_encoding": "base64-utf8-json",
            "pipewhy_metadata_base64": metadata,
        }
    )
    lines = ["digraph pipewhy {", "  graph [" + graph_attributes + "];"]
    for identifier, name_id in zip(page.node_ids, page.node_name_ids, strict=True):
        label = (
            display_label(page.names.resolve(name_id))
            if name_id != NULL_ID
            else f"[name unavailable; artifact {identifier}]"
        )
        attributes = _attributes(
            {
                "label": label,
                "pipewhy_artifact_id": str(identifier),
                "pipewhy_name_id": str(name_id),
                "pipewhy_name_available": str(name_id != NULL_ID).lower(),
                "pipewhy_selected_root": str(
                    identifier == page.selected_artifact_id
                ).lower(),
            }
        )
        lines.append("  " + _node(identifier) + " [" + attributes + "];")
    for row, edge_id in enumerate(page.columns["edge_id"]):
        attributes = _attributes(
            {
                "id": f"edge_{edge_id}",
                "label": f"{Relation(page.columns['relation_id'][row]).name} edge {edge_id}",
                "pipewhy_edge_id": str(edge_id),
                "pipewhy_relation_id": str(page.columns["relation_id"][row]),
                "pipewhy_evidence_id": str(page.columns["evidence_id"][row]),
                "pipewhy_transform_id": str(page.columns["transform_id"][row]),
            }
        )
        lines.append(
            "  "
            + _node(page.columns["source_id"][row])
            + " -> "
            + _node(page.columns["target_id"][row])
            + " ["
            + attributes
            + "];"
        )
    return "\n".join((*lines, "}", ""))
