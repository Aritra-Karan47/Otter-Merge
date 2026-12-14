"""AWS Lambda entrypoints for Otter-Merge (HTTP WSGI + EventBridge cleanup)."""

import app as otter_app


def cleanup_handler(event, context):
    """EventBridge Scheduler entrypoint for periodic S3/Postgres cleanup."""
    otter_app.load_aws_secrets()
    return otter_app.run_cleanup()


def http_handler(event, context):
    """API Gateway HTTP API / Function URL WSGI entrypoint."""
    otter_app.load_aws_secrets()
    import apigw_wsgi

    return apigw_wsgi.make_lambda_handler(otter_app.app)(event, context)
