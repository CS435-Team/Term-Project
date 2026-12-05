# Pipeline entry points

Run these with spark-submit. Implementations remain in their existing
locations for compatibility with published experiments and team scripts.
preprocess.py combines cleaning and feature generation in one Spark job.
pipeline/mvp.sh loads PROJECT_CONFIG (default local/project.env), exports
its settings, and invokes these entry points. Existing environment values
are overridden by values explicitly assigned in that trusted shell file.
