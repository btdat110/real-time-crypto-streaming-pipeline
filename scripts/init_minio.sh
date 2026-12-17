#!/bin/sh
# Runs in the one-shot `minio-init` container: creates the bucket and a
# dedicated access key for Spark that can only use that bucket. Spark never
# gets the MinIO root credentials. Safe to run on every start.
set -eu

: "${MINIO_BUCKET:?}" "${MINIO_SPARK_ACCESS_KEY:?}" "${MINIO_SPARK_SECRET_KEY:?}"

mc mb --ignore-existing "lake/${MINIO_BUCKET}"

cat > /tmp/lake-writer.json <<POLICY
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
      "Resource": ["arn:aws:s3:::${MINIO_BUCKET}"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                 "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
      "Resource": ["arn:aws:s3:::${MINIO_BUCKET}/*"]
    }
  ]
}
POLICY
# S3A needs DeleteObject: it emulates directory renames (used by Spark's
# metadata log) with copy + delete, and removes directory marker objects.

mc admin policy create lake lake-writer /tmp/lake-writer.json
mc admin user add lake "${MINIO_SPARK_ACCESS_KEY}" "${MINIO_SPARK_SECRET_KEY}"
# `policy attach` fails when the policy is already attached, so check first
# instead of hiding every error.
# Match the PolicyName line exactly: the access key itself may contain the
# policy name (spark-lake-writer contains lake-writer).
if mc admin user info lake "${MINIO_SPARK_ACCESS_KEY}" | grep -Eq '^PolicyName: (.*,)?lake-writer(,.*)?$'; then
    echo "Policy lake-writer already attached to ${MINIO_SPARK_ACCESS_KEY}"
else
    mc admin policy attach lake lake-writer --user "${MINIO_SPARK_ACCESS_KEY}"
fi
mc ls lake
