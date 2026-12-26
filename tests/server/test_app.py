import re

from waterbutler.server.app import api_to_handlers
from waterbutler.server.api import v0, v1


def test_unversioned_routes_keep_their_leading_slash():
    assert api_to_handlers(v0) == v0.HANDLERS


def test_versioned_route_matches_provider_url():
    routes = {handler: pattern for pattern, handler in api_to_handlers(v1)}
    pattern = routes[v1.provider.ProviderHandler]
    match = re.fullmatch(pattern, '/v1/resources/abc12/providers/osfstorage/docs/file.txt')
    assert match is not None
    assert match.groupdict() == {
        'resource': 'abc12',
        'provider': 'osfstorage',
        'path': '/docs/file.txt',
    }
