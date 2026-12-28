# KEDA for the local kind cluster ONLY. Azure uses deploy/azure/keda.mk.
#
# KEDA 2.21.1 and later request storage API version 2026-12-06, and Azurite 3.38.0
# supports versions only up to 2026-10-06. KEDA then cannot read any checkpoint.
# 2.21.0 requests 2026-06-06. Its Event Hubs scaler files are identical to those in
# 2.21.2, but it lacks the three security fixes of 2.21.2.
#
# Remove this pin once Azurite supports the newer API version.
KIND_KEDA_VERSION := 2.21.0
