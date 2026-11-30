# Multi-architecture build of the all-in-one image. Run from the repository root,
# normally through build.sh:
#   docker buildx bake -f siesta/dockerbase/AllInOne/docker-bake.hcl [--push | --load]
#
# The Spark base (siesta/dockerbase/Spark/Spark.dockerfile) is built as a dependency
# and fed straight into AllInOne.dockerfile, so it is never pulled (the Docker Hub
# image siesta/spark is unrelated and broken).
#
# The release workflow also builds the "spark-base" and "api" targets and publishes
# them as balaktsis/siesta-spark and balaktsis/siesta-api, the images docker-compose.yml
# pulls instead of building them.

variable "TAGS" {
  default = "balaktsis/siesta:latest"
}

variable "PLATFORMS" {
  default = "linux/amd64,linux/arm64"
}

variable "MINIO_IMAGE" {
  default = "chainguard/minio:latest"
}

variable "REVISION" {
  default = "unknown"
}

group "default" {
  targets = ["siesta"]
}

variable "SPARK_TAGS" {
  default = ""
}

variable "API_TAGS" {
  default = ""
}

# Also published on its own as balaktsis/siesta-spark (Spark image of docker-compose.yml).
target "spark-base" {
  context    = "siesta/dockerbase/Spark"
  dockerfile = "Spark.dockerfile"
  platforms  = split(",", PLATFORMS)
  tags       = SPARK_TAGS == "" ? [] : split(",", SPARK_TAGS)
  labels = {
    "org.opencontainers.image.source"   = "https://github.com/siesta-tool/siesta"
    "org.opencontainers.image.revision" = REVISION
  }
}

# balaktsis/siesta-api: the API image of docker-compose.yml (dependencies only, the code
# is mounted at runtime), built on spark-base.
target "api" {
  context    = "."
  dockerfile = "siesta/dockerbase/API/API.dockerfile"
  contexts = {
    spark-base = "target:spark-base"
  }
  args = {
    BASE_IMAGE = "spark-base"
  }
  platforms = split(",", PLATFORMS)
  tags      = API_TAGS == "" ? [] : split(",", API_TAGS)
  labels = {
    "org.opencontainers.image.source"   = "https://github.com/siesta-tool/siesta"
    "org.opencontainers.image.revision" = REVISION
  }
}

target "siesta" {
  context    = "."
  dockerfile = "siesta/dockerbase/AllInOne/AllInOne.dockerfile"
  contexts = {
    spark-base = "target:spark-base"
  }
  args = {
    BASE_IMAGE  = "spark-base"
    MINIO_IMAGE = MINIO_IMAGE
  }
  platforms = split(",", PLATFORMS)
  # TAGS="" builds untagged (CI pushes each architecture by digest, then tags the merged image)
  tags      = TAGS == "" ? [] : split(",", TAGS)
  labels = {
    # GitHub links ghcr.io packages to the repository named here.
    "org.opencontainers.image.source"   = "https://github.com/siesta-tool/siesta"
    "org.opencontainers.image.revision" = REVISION
  }
}
