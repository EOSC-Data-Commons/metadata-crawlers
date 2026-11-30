"""
Checks that a record has valid, populated DataCite fields.

Steps: (1) get the record as DataCite XML (directly for DataCite prefixes, through the same XSLT the
harvest pipeline uses for Dublin Core / DDI), (2) convert it to a dict shaped like record_schema.json,
(3) validate the dict with jsonschema and return readable problems.
"""

import json
import xml.etree.ElementTree as ET
from pathlib import Path

from jsonschema import Draft7Validator

from settings import settings
from oaipmh.formats import SUPPORTED_PREFIXES

XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"
VALIDATOR = Draft7Validator(json.loads(Path(__file__).with_name("record_schema.json").read_text()))



def local_name(name: str) -> str:
    """
    Removes the namespace from an XML tag or attribute name.

    Args:
        name: e.g. "{http://datacite.org/schema/kernel-4}title".

    Returns:
        The local name, e.g. "title".
    """
    return name.rpartition("}")[2]



def children(element: ET.Element | None, name: str) -> list[ET.Element]:
    """
    Returns the direct children of an element with a given local name, whatever their namespace.

    Args:
        element: parent element (None gives an empty list).
        name: local name to look for.

    Returns:
        List of matching child elements.
    """
    return [child for child in (element if element is not None else []) if local_name(child.tag) == name]



def text_of(element: ET.Element) -> str:
    """
    Returns all text inside an element, trimmed.

    Args:
        element: the element to read.

    Returns:
        The text, "" when there is none.
    """
    return "".join(element.itertext()).strip()



def clean(values: dict) -> dict:
    """
    Drops empty values so a missing field and an empty field are reported the same way.

    Args:
        values: dict that may contain None or empty strings/lists.

    Returns:
        The dict without empty entries.
    """
    return {key: value for key, value in values.items() if value not in (None, "", [], {})}



def datacite_to_dict(resource: ET.Element) -> dict:
    """
    Converts a DataCite <resource> element into the dict shape of record_schema.json.

    Only the fields the schema knows are produced; anything else in the record is ignored.

    Args:
        resource: the DataCite <resource> element (any kernel version).

    Returns:
        The record as a dict.
    """
    identifier = next(iter(children(resource, "identifier")), None)
    alternates = [
        clean({
            "alternateIdentifier": text_of(el),
            "alternateIdentifierType": el.get("alternateIdentifierType"),
        })
        for parent in children(resource, "alternateIdentifiers") for el in children(parent, "alternateIdentifier")
    ]

    # The landing-page URL is not part of DataCite XML: take an alternate identifier of type URL,
    # otherwise build it from the DOI.
    url = next((a["alternateIdentifier"] for a in alternates if (a.get("alternateIdentifierType") or "").upper() == "URL"), None)
    if url is None and identifier is not None and (identifier.get("identifierType") or "").upper() == "DOI":
        url = f"https://doi.org/{text_of(identifier)}"

    creators = []
    for parent in children(resource, "creators"):
        for creator in children(parent, "creator"):
            name = next(iter(children(creator, "creatorName")), None)
            creators.append(clean({
                "creatorName": text_of(name) if name is not None else None,
                "nameType": name.get("nameType") if name is not None else None,
                "givenName": " ".join(text_of(e) for e in children(creator, "givenName")),
                "familyName": " ".join(text_of(e) for e in children(creator, "familyName")),
                "nameIdentifiers": [
                    clean({"nameIdentifier": text_of(e), "nameIdentifierScheme": e.get("nameIdentifierScheme")})
                    for e in children(creator, "nameIdentifier")
                ],
            }))

    resource_type = next(iter(children(resource, "resourceType")), None)
    year = next(iter(children(resource, "publicationYear")), None)

    return clean({
        "url": url,
        "titles": [
            clean({"title": text_of(e), "lang": e.get(XML_LANG), "titleType": e.get("titleType")})
            for parent in children(resource, "titles") for e in children(parent, "title")
        ],
        "creators": creators,
        "subjects": [
            clean({
                "subject": text_of(e), "lang": e.get(XML_LANG), "subjectScheme": e.get("subjectScheme"),
                "schemaUri": e.get("schemeURI"), "valueUri": e.get("valueURI"),
                "classificationCode": e.get("classificationCode"),
            })
            for parent in children(resource, "subjects") for e in children(parent, "subject")
        ],
        "alternateIdentifiers": alternates,
        "publicationYear": text_of(year) if year is not None else None,
        "descriptions": [
            clean({"description": text_of(e), "descriptionType": e.get("descriptionType"), "lang": e.get(XML_LANG)})
            for parent in children(resource, "descriptions") for e in children(parent, "description")
        ],
        "dates": [
            clean({"date": text_of(e), "dateType": e.get("dateType")})
            for parent in children(resource, "dates") for e in children(parent, "date")
        ],
        "types": clean({
            "resourceType": text_of(resource_type) if resource_type is not None else None,
            "resourceTypeGeneral": resource_type.get("resourceTypeGeneral") if resource_type is not None else None,
        }),
        "formats": [text_of(e) for parent in children(resource, "formats") for e in children(parent, "format")],
        "rightsList": [
            clean({"rights": text_of(e), "rightsUri": e.get("rightsURI")})
            for parent in children(resource, "rightsList") for e in children(parent, "rights")
        ],
    })



def load_xslt(path: str):
    """
    Loads and caches an XSLT transform.

    Args:
        path: file path of the .xsl file.

    Returns:
        A compiled lxml XSLT.
    """
    from lxml import etree
    return etree.XSLT(etree.parse(path))



def to_datacite_resource(metadata_child: ET.Element, metadata_prefix: str) -> ET.Element | None:
    """
    Gets the DataCite <resource> of a record, running the pipeline's XSLT for Dublin Core / DDI.

    Args:
        metadata_child: first child of the record's <metadata> element.
        metadata_prefix: the selected metadata prefix.

    Returns:
        The <resource> element, or None when it cannot be produced (no XSLT configured, or no resource found).
    """
    family = SUPPORTED_PREFIXES.get(metadata_prefix)
    if family == "DataCite":
        root = metadata_child
    else:
        xslt_path = {"Dublin Core": settings.DC_TO_DATACITE_XSLT, "DDI": settings.DDI_TO_DATACITE_XSLT}.get(family)
        if not xslt_path:
            return None
        from lxml import etree
        result = load_xslt(xslt_path)(etree.fromstring(ET.tostring(metadata_child)))
        root = ET.fromstring(etree.tostring(result))
    return next((el for el in root.iter() if local_name(el.tag) == "resource"), None)



def validate_datacite_fields(metadata_child: ET.Element, metadata_prefix: str) -> list[str]:
    """
    Validates one record against record_schema.json.

    Args:
        metadata_child: first child of the record's <metadata> element.
        metadata_prefix: the selected metadata prefix.

    Returns:
        List of readable problems like "creators.0: 'creatorName' is a required property";
        empty when the record is fine or when it cannot be converted for this prefix (no XSLT set).
    """
    resource = to_datacite_resource(metadata_child, metadata_prefix)
    if resource is None:
        if SUPPORTED_PREFIXES.get(metadata_prefix) == "DataCite":
            return ["No DataCite <resource> element found in the record."]
        return []
    errors = sorted(VALIDATOR.iter_errors(datacite_to_dict(resource)), key = lambda e: [str(p) for p in e.absolute_path])
    return [f"{'.'.join(str(p) for p in e.absolute_path) or 'record'}: {e.message}" for e in errors]