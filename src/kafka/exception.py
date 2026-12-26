class TopologyError(Exception):
    pass


class InvalidCatalogError(TopologyError):
    pass


class AdmissionError(TopologyError):
    pass
