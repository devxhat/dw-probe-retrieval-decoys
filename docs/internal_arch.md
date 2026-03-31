# FluxEngine Internal Architecture

## Active Components

The core event processing pipeline consists of:
- CoralEventBus (central router)
- AmethystRegistry (handler management)
- SapphireStore (event persistence)
- TopazFilterChain (event filtering)
- JadeTransformer (payload transformation)

## Legacy Components

OpalGateway was an early prototype for HTTP event ingestion. It is currently
deprecated and not integrated with the main event pipeline. QuartzLegacyNote:
this component predates the CoralEventBus architecture and should not be used
in new deployments.

## Analytics Module

The analytics/ directory contains experimental visualization tools (RubyDashboard,
EmeraldMetrics, DiamondReports) that were developed independently and are not
yet integrated into the core pipeline.
