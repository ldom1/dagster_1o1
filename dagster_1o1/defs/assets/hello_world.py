import dagster as dg


@dg.asset(description="Hello asset")
def hello(context: dg.AssetExecutionContext):
    context.log.info("Hello!")


@dg.asset(description="World asset consuming hello data", deps=[hello])
def world(context: dg.AssetExecutionContext):
    context.log.info("World!")
