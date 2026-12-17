from httpx2 import AsyncClient, MockTransport, Request, Response

from pipelines.rj_segur__forca_municipal.check_api import check_endpoints, describe, first
from pipelines.rj_segur__forca_municipal.helpers.api import FMApi


def answer(request: Request) -> Response:
    """Serve a page for every path, and a 503 for the missions."""
    if request.url.path == "/api/login":
        return Response(200, json={"accessToken": "token"})

    if request.url.path == "/api/qmd/missoes":
        return Response(503, text="down")

    return Response(200, json={"data": [{"Id": 5, "UnitId": "u1"}], "totalItems": 1, "totalPages": 1})


def test_a_page_is_summarized_by_its_items_and_totals() -> None:
    """Count the items of `data`, and show the totals of the page."""
    response = Response(200, json={"data": [{"Id": 1}], "totalItems": 40, "totalPages": 4})

    assert describe(response) == "items=1 totalItems=40 totalPages=4"


def test_a_response_with_no_page_fields_shows_dashes() -> None:
    """Show a dash for each total that is missing, and for a `data` that is no list."""
    assert describe(Response(200, json={"data": "x"})) == "items=- totalItems=- totalPages=-"


def test_a_response_that_is_not_json_is_summarized_by_its_size() -> None:
    """Give the bytes and the type of a body such as KML."""
    response = Response(200, content=b"<kml/>", headers={"content-type": "application/xml"})

    assert describe(response) == "6 bytes (application/xml)"


def test_the_first_item_gives_its_field_as_text() -> None:
    """Read a field of the first item of `data`, such as the id of a QMD."""
    response = Response(200, json={"data": [{"Id": 7}, {"Id": 8}]})

    assert first(response, "Id") == "7"


def test_nothing_comes_from_a_missing_response_or_an_empty_list() -> None:
    """Return nothing when the call failed, the list is empty or the field is absent."""
    assert first(None, "Id") is None
    assert first(Response(200, json={"data": []}), "Id") is None
    assert first(Response(200, json={"data": [{"Other": 1}]}), "Id") is None


async def test_every_endpoint_is_called_and_a_failed_one_has_no_response() -> None:
    """Call the endpoints that need an id, and keep the failure with no response."""
    client = AsyncClient(base_url="https://api.test", transport=MockTransport(answer))
    api = FMApi(client, ("user", "password"), 1)

    try:
        await api.log_in()
        results = await check_endpoints(api)
    finally:
        await client.aclose()

    assert [path for path, response in results.items() if response is None] == ["/api/qmd/missoes"]
    assert {"/api/qmd/{id}", "/api/qmd/{id}/kml", "/api/unit/positions"} <= results.keys()
