from typing import Any

from cognite_function_apps import FunctionApp, create_function_service, create_introspection_app

app = FunctionApp(title="My Function App", version="1.0.0")
introspection = create_introspection_app()


@app.get("/hello")
def hello() -> dict[str, Any]:
    return {"message": "Hello, world!"}


handle = create_function_service(introspection, app)

__all__ = ["handle"]
