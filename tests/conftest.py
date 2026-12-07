import sys
from pathlib import Path

import pytest

# Add project root to sys.path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from app import app as flask_app


@pytest.fixture
def app():
    """Provide the Flask app instance."""
    return flask_app


@pytest.fixture
def client(app):
    """Provide a test client for the Flask app."""
    return app.test_client()


@pytest.fixture
def create_room(client):
    """Helper fixture to create a fresh room for testing."""
    def _create_room(name="test_room"):
        response = client.post("/rooms", json={"name": name})
        assert response.status_code == 201
        return response.get_json()
    return _create_room
