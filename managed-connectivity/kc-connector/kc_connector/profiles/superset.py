# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The Apache Superset source profile.

How DataHub's Superset source maps to the BI category:

  Superset                 DataHub                       Knowledge Catalog
  Superset instance        no entity; the recipe's       instance
                           `platform_instance`
  dashboard                dashboard                     dashboard
  chart                    chart                         chart
  dataset                  dataset                       dataset
  charts of a dashboard    the dashboard's charts        entry links
  dataset that a chart     the chart's inputs            entry links
  reads
  tag                      tag                           `business-tags` of the
                                                         objects that have it
  warehouse table that a   named in the dataset's        not imported
  dataset reads            upstreams; no entity

Superset has no folders: every dashboard, chart and dataset is under the
instance. A dashboard and a chart are identified by the number that Superset
gives them. The extractor puts the recipe's `platform_instance` in front of
that number in its identifiers; the profile takes it off again.

The extractor identifies a dataset by the names of its database, its schema
and itself, and not by its number, and it does not put the platform instance
into that identifier. The profile takes the number from the dataset's link to
Superset, so that a dataset that is renamed keeps its entry.

The extractor writes no platform instance aspect on any entity.
"""

from collections.abc import Mapping, Sequence
import re
import types
from typing import Any
import urllib.parse

from kc_connector.categories import bi
from kc_connector.core import model
from kc_connector.core import urls
from kc_connector.profiles import bi_common

_SYSTEM = "superset"
_DASHBOARD_PREFIX = "urn:li:dashboard:(superset,"
_CHART_PREFIX = "urn:li:chart:(superset,"
# `DATABASE.SCHEMA.NAME` of a dataset, as the extractor joins them.
_DATASET_URN_RE = re.compile(
    r"urn:li:dataset:\(urn:li:dataPlatform:superset,(.+),[A-Z0-9_]+\)"
)
# The extractor makes tags of its own with this prefix, for example
# `superset:virtual` on a dataset that is defined by a query.
_TAG_PREFIX = "urn:li:tag:"
_EXTRACTOR_TAG_PREFIX = "superset:"
_VIRTUAL_TAG = "superset:virtual"
_CLOSING_DELIMITERS: Mapping[str, str] = types.MappingProxyType({
    "{": "}",
    "(": ")",
    "[": "]",
})
# Case-insensitive SQL string literal prefixes (BigQuery, Postgres, SQL Server).
_SQL_STRING_PREFIXES = frozenset({"b", "e", "n", "r", "x", "br", "rb"})


class SupersetProfile(model.Profile):
  """DataHub's `superset` source."""

  source_type = "superset"
  platform = "superset"
  category = bi.MAPPING
  # Superset has no folders: a run owns no folder entries.
  levels = (bi.INSTANCE, bi.DASHBOARD, bi.CHART, bi.DATASET)
  entry_source_system = "Superset"
  properties_system = "SUPERSET"
  fqn_system = bi_common.fqn_system(_SYSTEM)
  fqn_subtypes = bi_common.fqn_subtypes(levels)
  key_setting = "platform_instance"
  recipe_settings = ("platform_instance",)
  recipe_rules = (
      model.RecipeRule(
          setting="ingest_datasets",
          allowed=(True,),
          required=True,
          reason=(
              "otherwise the extractor reports no datasets and the"
              " import deletes existing dataset entries"
          ),
      ),
      model.RecipeRule(
          setting="ingest_dashboards",
          allowed=(True,),
          required=False,
          reason=(
              "otherwise the extractor reports no dashboards and the"
              " import deletes existing dashboard entries"
          ),
      ),
      model.RecipeRule(
          setting="ingest_charts",
          allowed=(True,),
          required=False,
          reason=(
              "otherwise the extractor reports no charts and the"
              " import deletes existing chart entries"
          ),
      ),
  )
  normal_warnings = (
      model.WarningRule(
          title="Missing position_json",
          message="Dashboard detail returned no position_json.",
          meaning=(
              "Superset gave no layout for a dashboard; the extractor then"
              " asks Superset for the charts of the dashboard directly"
          ),
      ),
  )
  aspects_read = frozenset({
      "dashboardInfo",
      "chartInfo",
      "datasetProperties",
      "schemaMetadata",
      "ownership",
      "globalTags",
  })
  # The extractor writes no platform instance aspect, and a dataset and a tag
  # do not have the instance in their identifiers either.
  instance_less_entity_types = frozenset(
      {"dashboard", "chart", "dataset", "tag"}
  )

  def top_level(
      self, key: str, settings: Mapping[str, Any]
  ) -> model.SourceObject:
    return bi_common.top_level(key, "INSTANCE")

  def convert(
      self, entities: Sequence[model.Entity], settings: Mapping[str, Any]
  ) -> model.Conversion:
    key = settings["platform_instance"]
    objects: list[model.SourceObject] = []
    skipped: list[model.Skipped] = []
    problems: list[model.Problem] = []
    for entity in entities:
      if entity.entity_type == "dashboard":
        result = _dashboard(entity, key)
      elif entity.entity_type == "chart":
        result = _chart(entity, key)
      elif entity.entity_type == "dataset":
        result = _dataset(entity)
      elif entity.entity_type == "tag":
        result = model.Skipped(
            entity.urn, "tag, written on the objects that have it"
        )
      else:
        result = model.Problem(
            entity.urn,
            f"entities of type {entity.entity_type!r} are not known to come"
            " from the Superset extractor",
        )
      if isinstance(result, model.SourceObject):
        objects.append(result)
      elif isinstance(result, model.Skipped):
        skipped.append(result)
      else:
        problems.append(result)
    return model.Conversion(
        tuple(objects),
        tuple(skipped),
        tuple(problems),
        links=bi_common.links(entities, {obj.urn: obj for obj in objects}),
    )


def _dashboard(
    entity: model.Entity, key: str
) -> model.SourceObject | model.Problem:
  """Maps a dashboard."""
  dashboard_id = bi_common.own_id(entity.urn, _DASHBOARD_PREFIX, key)
  info = entity.aspects.get("dashboardInfo", {})
  title = bi_common.text(info.get("title"))
  if dashboard_id is None or title is None:
    return model.Problem(
        entity.urn,
        "the dashboard has no ID of this instance or no title in Superset",
    )
  custom = bi_common.custom_properties(info)
  aspects = _aspects(entity)
  bi_common.add_aspect(
      aspects, bi.SOURCE_CERTIFICATION_ASPECT, _certification(custom)
  )
  properties = {}
  status = _custom_text(custom, "Status")
  if status:
    properties["status"] = status
  bi_common.add_external_url(
      properties, info.get("externalUrl"), info.get("dashboardUrl")
  )
  return model.SourceObject(
      level=bi.DASHBOARD,
      name=dashboard_id,
      display_name=title,
      native_type="DASHBOARD",
      properties=properties,
      urn=entity.urn,
      # Superset has no folders.
      parent_urn=None,
      aspects=aspects,
      description=bi_common.text(info.get("description")),
  )


def _chart(
    entity: model.Entity, key: str
) -> model.SourceObject | model.Problem:
  """Maps a chart."""
  chart_id = bi_common.own_id(entity.urn, _CHART_PREFIX, key)
  info = entity.aspects.get("chartInfo", {})
  title = bi_common.text(info.get("title"))
  if chart_id is None or title is None:
    return model.Problem(
        entity.urn,
        "the chart has no ID of this instance or no title in Superset",
    )
  custom = bi_common.custom_properties(info)
  aspects = _aspects(entity)
  bi_common.add_aspect(
      aspects,
      bi.CHART_ASPECT,
      bi_common.chart(
          chart_type=info.get("type"),
          measures=custom.get("Metrics"),
          dimensions=_clean_dimensions(custom.get("Dimensions")),
      ),
  )
  properties: dict[str, str] = {}
  bi_common.add_external_url(
      properties, info.get("externalUrl"), info.get("chartUrl")
  )
  # Chart filters can hold literal data values, so they are not imported.
  return model.SourceObject(
      level=bi.CHART,
      name=chart_id,
      display_name=title,
      native_type="CHART",
      properties=properties,
      urn=entity.urn,
      parent_urn=None,
      aspects=aspects,
      description=bi_common.text(info.get("description")),
  )


def _dataset_id(url: str | None) -> str | None:
  """Returns the ASCII numeric `datasource_id` query parameter of `url`."""
  if not url:
    return None
  try:
    query = urllib.parse.urlsplit(url).query
  except ValueError:
    return None
  values = urllib.parse.parse_qs(query, keep_blank_values=True).get(
      "datasource_id"
  )
  if not values or len(values) != 1:
    return None
  dataset_id = values[0]
  if not (dataset_id.isascii() and dataset_id.isdigit()):
    return None
  return dataset_id


def _dataset(entity: model.Entity) -> model.SourceObject | model.Problem:
  """Maps a dataset."""
  match = _DATASET_URN_RE.fullmatch(entity.urn)
  info = entity.aspects.get("datasetProperties", {})
  name = bi_common.text(info.get("name"))
  url = urls.sanitize_external_url(info.get("externalUrl"))
  dataset_id = _dataset_id(url)
  if not match or name is None or url is None or dataset_id is None:
    return model.Problem(
        entity.urn,
        "the dataset is not a Superset dataset with a name and with its"
        " number in its link to Superset",
    )
  # Where Superset reads the dataset: `DATABASE.SCHEMA.NAME`.
  properties = {"qualified_name": match.group(1), "externalUrl": url}
  schema, omitted_schema_fields = bi_common.schema(entity.aspects)
  return model.SourceObject(
      level=bi.DATASET,
      name=dataset_id,
      display_name=name,
      native_type="VIRTUAL_DATASET" if _is_virtual(entity) else "DATASET",
      properties=properties,
      urn=entity.urn,
      parent_urn=None,
      schema=schema,
      aspects=_aspects(entity),
      description=bi_common.text(info.get("description")),
      omitted_schema_fields=omitted_schema_fields,
  )


def _tags(entity: model.Entity) -> list[Any]:
  global_tags = entity.aspects.get("globalTags")
  tags = global_tags.get("tags") if isinstance(global_tags, Mapping) else None
  return tags if isinstance(tags, list) else []


def _tag_name(tag: Any) -> str | None:
  """Returns the URL-decoded tag name of a `globalTags` entry, or None."""
  if not isinstance(tag, Mapping):
    return None
  urn = tag.get("tag")
  if not isinstance(urn, str) or not urn.startswith(_TAG_PREFIX):
    return None
  return urllib.parse.unquote(urn[len(_TAG_PREFIX) :])


def _is_virtual(entity: model.Entity) -> bool:
  """Returns whether the extractor marks a dataset as defined by a query."""
  return any(_tag_name(tag) == _VIRTUAL_TAG for tag in _tags(entity))


def _aspects(entity: model.Entity) -> dict[str, Mapping[str, Any]]:
  """Returns the owners and the tags of an entity, as aspects.

  The tags that the extractor makes itself are not tags in Superset and are
  left out.

  Args:
    entity: The entity.
  """
  own_tags = [
      tag
      for tag in _tags(entity)
      if not (
          (name := _tag_name(tag)) is not None
          and name.startswith(_EXTRACTOR_TAG_PREFIX)
      )
  ]
  aspects: dict[str, Mapping[str, Any]] = {}
  bi_common.add_aspect(
      aspects, bi.CONTACTS_ASPECT, bi_common.contacts(entity.aspects)
  )
  bi_common.add_aspect(
      aspects,
      bi.BUSINESS_TAGS_ASPECT,
      bi_common.business_tags({"globalTags": {"tags": own_tags}}),
  )
  return aspects


def _custom_text(custom: Mapping[str, str], key: str) -> str | None:
  """Returns a non-empty custom property value that is not Python's 'None'."""
  value = custom.get(key, "").strip()
  if not value or value == "None":
    return None
  return value


def _find_closing_quote(value: str, start: int) -> int | None:
  """Returns the index of the closing quote matching `value[start]`, or None."""
  quote = value[start]
  i = start + 1
  length = len(value)
  while i < length:
    ch = value[i]
    # Backslash escaping handles Python dict reprs (`str(dict)`) as well as
    # BigQuery/MySQL string literals (a trailing literal `\` in standard-SQL
    # strings is a known tradeoff).
    if ch == "\\":
      i += 2
      continue
    if ch == quote:
      return i
    i += 1
  return None


def _is_opening_quote(value: str, idx: int) -> bool:
  """Returns whether `value[idx]` (`'` or `"`) can open a quoted literal."""
  if idx == 0:
    return True
  prev = value[idx - 1]
  # Possessives/unit suffixes after closing brackets (e.g. `foo (bar)'s`) are
  # not opening quotes.
  if prev in (")", "]"):
    return False
  if prev.isalnum() or prev == "_":
    start = idx - 1
    while start > 0 and (
        value[start - 1].isalnum() or value[start - 1] == "_"
    ):
      start -= 1
    return value[start:idx].lower() in _SQL_STRING_PREFIXES
  return True


def _at_token_start(value: str, idx: int) -> bool:
  """Returns whether `value[idx]` starts a top-level `, `-delimited token."""
  pos = idx
  while pos > 0 and value[pos - 1].isspace():
    pos -= 1
  return pos == 0 or (
      pos < idx and value[pos - 1] == "," and value[pos] == " "
  )


def _matched_spans(value: str) -> list[tuple[int, int]]:
  """Returns `(start, end)` spans of balanced brackets and quoted strings."""
  spans: list[tuple[int, int]] = []
  stack: list[tuple[str, int]] = []
  exhausted_quotes: set[str] = set()
  i = 0
  length = len(value)
  while i < length:
    ch = value[i]
    if ch in ("'", '"'):
      if _is_opening_quote(value, i) and ch not in exhausted_quotes:
        close = _find_closing_quote(value, i)
        if close is not None:
          spans.append((i, close))
          i = close + 1
          continue
        exhausted_quotes.add(ch)
    elif ch in _CLOSING_DELIMITERS:
      # Restrict top-level `{` to token starts so stray braces in plain names
      # (such as `bad{name`) cannot bridge over an intervening SQL dict.
      if ch != "{" or stack or _at_token_start(value, i):
        stack.append((_CLOSING_DELIMITERS[ch], i))
    elif stack and ch == stack[-1][0]:
      _, open_idx = stack.pop()
      spans.append((open_idx, i))
    i += 1
  return spans


def _span_tree(
    value: str, spans: list[tuple[int, int]]
) -> tuple[list[tuple[int, int]], list[list[int]], list[list[int]]]:
  """Organizes nested/disjoint spans and `, ` positions into a tree."""
  ordered = [(-1, len(value)), *sorted(spans, key=lambda s: (s[0], -s[1]))]
  children: list[list[int]] = [[] for _ in ordered]
  commas: list[list[int]] = [[] for _ in ordered]
  active: list[int] = [0]
  span_idx = 1
  span_count = len(ordered)
  i = 0
  length = len(value)
  while i < length:
    while len(active) > 1 and ordered[active[-1]][1] < i:
      active.pop()
    while span_idx < span_count and ordered[span_idx][0] == i:
      children[active[-1]].append(span_idx)
      active.append(span_idx)
      span_idx += 1
    if value[i] == "," and i + 1 < length and value[i + 1] == " ":
      commas[active[-1]].append(i)
    i += 1
  return ordered, children, commas


def _split_segment(
    lo: int,
    hi: int,
    split_commas: list[int],
    child_nodes: list[int],
    spans: list[tuple[int, int]],
) -> list[tuple[int, int, list[int]]]:
  """Splits `(lo, hi)` at `split_commas`, distributing `child_nodes`."""
  parts: list[tuple[int, int, list[int]]] = []
  seg_lo = lo
  child_idx = 0
  child_count = len(child_nodes)
  for comma in split_commas:
    seg_children: list[int] = []
    while child_idx < child_count and spans[child_nodes[child_idx]][1] < comma:
      seg_children.append(child_nodes[child_idx])
      child_idx += 1
    parts.append((seg_lo, comma, seg_children))
    seg_lo = comma + 2
  parts.append((seg_lo, hi, child_nodes[child_idx:]))
  return parts


def _clean_dimensions(value: str | None) -> str | None:
  """Drops raw ad-hoc groupby dict reprs and `_custom_label` suffixes.

  DataHub joins Superset `groupby` entries with `, `, stringifying unlabeled
  ad-hoc SQL dicts via `str(item)` and suffixing labeled ad-hoc dicts with
  `_custom_label`. Neither is a plain column name and both can carry SQL text,
  so they are omitted before `bi_common.chart` splits on `, `.

  Balanced `{...}`, `(...)`, `[...]`, and quoted strings are kept intact while
  splitting so `, ` inside SQL expressions (such as `COALESCE(a, b)` or
  `IN ('a', 'b')`) cannot leak fragments of a `_custom_label` entry. If a kept
  token still spans `, ` (for example when unmatched delimiters in two plain
  names accidentally pair across an intervening SQL expression), its bridging
  spans are peeled so swallowed SQL dicts or `_custom_label` entries are still
  dropped.

  Args:
    value: The raw `Dimensions` string from `ChartInfo.customProperties`.

  Returns:
    The remaining plain dimension names joined with `, `, or None if none stay.
  """
  if not value:
    return None
  spans, children, commas = _span_tree(value, _matched_spans(value))
  has_comma = [bool(c) for c in commas]
  for node in range(len(spans) - 1, -1, -1):
    if not has_comma[node] and any(has_comma[ch] for ch in children[node]):
      has_comma[node] = True

  kept: list[str] = []
  worklist: list[tuple[int, int, list[int]]] = list(
      reversed(_split_segment(0, len(value), commas[0], children[0], spans))
  )
  while worklist:
    lo, hi, child_nodes = worklist.pop()
    while lo < hi and value[lo].isspace():
      lo += 1
    while hi > lo and value[hi - 1].isspace():
      hi -= 1
    if (
        lo >= hi
        or value.startswith("{", lo, hi)
        or value.endswith("_custom_label", lo, hi)
    ):
      continue
    if not any(has_comma[ch] for ch in child_nodes):
      kept.append(value[lo:hi])
      continue
    exposed_commas: list[int] = []
    cur_children = child_nodes
    while not exposed_commas and cur_children:
      next_children: list[int] = []
      for ch in cur_children:
        if has_comma[ch]:
          exposed_commas.extend(commas[ch])
          next_children.extend(children[ch])
      cur_children = next_children
    if not exposed_commas:
      kept.append(value[lo:hi])
      continue
    worklist.extend(
        reversed(_split_segment(lo, hi, exposed_commas, cur_children, spans))
    )
  return ", ".join(kept) or None


def _certification(custom: Mapping[str, str]) -> Mapping[str, Any] | None:
  """Maps the certification of a dashboard to `source-certification`.

  Args:
    custom: The extractor's properties of the dashboard.

  Returns:
    The data, or None if the extractor does not say whether the dashboard is
    certified: the aspect is then left out.
  """
  certified = {"true": True, "false": False}.get(custom.get("IsCertified", ""))
  if certified is None:
    return None
  data: dict[str, Any] = {"certified": certified}
  if certified:
    certified_by = _custom_text(custom, "CertifiedBy")
    if certified_by:
      data["certifiedBy"] = certified_by
    note = _custom_text(custom, "CertificationDetails")
    if note:
      data["note"] = note
  return data
