import json
import logging
import os
import tarfile
import traceback
from pathlib import Path

import rac_schema_validator
import shortuuid
from asnake.aspace import ASpace

from src.helpers import get_client_with_role, validate_package_data

logging.basicConfig(
    level=int(os.environ.get('LOGGING_LEVEL', logging.INFO)),
    format='%(filename)s::%(funcName)s::%(lineno)s %(message)s')


class PackageDiscoverer(object):

    def __init__(self,
                 package_id,
                 as_baseurl,
                 as_username,
                 as_password,
                 iiif_bucket,
                 s3_role_arn,
                 sns_role_arn,
                 sns_topic,
                 source_bucket,
                 assembly_bucket,
                 ebs_path):
        self.package_id = package_id
        self.iiif_bucket = iiif_bucket
        self.s3_role_arn = s3_role_arn
        self.service_name = 'digital_ingest_discovery'
        self.sns_role_arn = sns_role_arn
        self.sns_topic = sns_topic
        self.source_bucket = source_bucket
        self.assembly_bucket = assembly_bucket
        self.ebs_path = ebs_path
        self.as_client = ASpace(
            baseurl=as_baseurl,
            username=as_username,
            password=as_password).client

    def run(self):
        logging.debug(
            f'Discovery started for package {self.package_id}.')
        try:
            downloaded_path = Path(self.ebs_path, f"{self.package_id}.tar.gz")
            self.download(downloaded_path)
            package_filepath, package_data = self.unpack(downloaded_path)
            if package_data.get('origin') == 'digitization':
                self.deliver_to_iiif_pipeline(package_filepath)
            package_size = self.get_package_size(package_filepath)
            self.cleanup_successful_job()
            self.deliver_success_notification(package_data, package_size)
            logging.info(
                f'Package {self.package_id} successfully discovered.')
        except Exception as e:
            logging.exception(e)
            self.deliver_failure_notification(e)

    def download(self, download_path):
        """Downloads package from S3 bucket.

        Returns:
            package_path (pathlib.Path): path to package binary
        """
        s3_client = get_client_with_role('s3', self.s3_role_arn)
        s3_client.download_file(
            self.source_bucket,
            f"{self.package_id}.tar.gz",
            download_path)
        logging.debug(f'Package downloaded to {download_path}.')
        return download_path

    def unpack(self, downloaded_path):
        """Unzips package and handles contents.

        Args:
            downloaded_path (pathlib.Path): location of downloaded package binary.

        Returns:
            package_path (pathlib.Path): location of unpacked package.
            data (dict): data about the package
        """
        with tarfile.open(downloaded_path, "r:gz") as outer_tar:
            """Extract and validate JSON data"""
            json_file = outer_tar.extractfile(f"{self.package_id}/{self.package_id}.json")
            package_data = json.load(json_file)

            """Validate and restructure package data"""
            updated_package_data = self.handle_package_data(package_data)

            """Extract and save nested package binary as .tar.gz"""
            extracted_path = str(Path(self.ebs_path, self.package_id, f"{self.package_id}.tar.gz"))
            outer_tar.extract(f"{self.package_id}/{self.package_id}.tar.gz", path=self.ebs_path)
            s3_client = get_client_with_role('s3', self.s3_role_arn)
            s3_client.upload_file(
                extracted_path,
                self.assembly_bucket,
                f"{self.package_id}.tar.gz",
                ExtraArgs={'ContentType': 'application/gzip'})
        return extracted_path, updated_package_data

    def handle_package_data(self, package_data):
        """Validates and transforms package data."""
        try:
            validate_package_data(package_data, f"{package_data.get('origin', 'aurora')}_bag.json")
        except rac_schema_validator.exceptions.ValidationError as e:
            raise Exception(
                f"Invalid package data: {e} \n{package_data}")

        if not package_data.get('identifiers'):
            package_data['identifiers'] = {}

        """Move ArchivesSpace URI to identifiers"""
        as_uri = package_data.get('archivesspace_identifier')
        if as_uri:
            package_data['identifiers'].update({'archivesspace_archival_object': as_uri})

            """Add ArchivesSpace Ref ID"""
            as_ref_id = self.get_as_ref_id(as_uri)
            package_data['identifiers'].update({'archivesspace_ref_id': as_ref_id})

            """Add DIMES ID to identifiers"""
            package_data['identifiers'].update({'dimes_object': shortuuid.uuid(name=as_uri)})

        """Move Aurora package URL (if it exists) to identifiers"""
        if package_data.get('origin', 'aurora') == 'aurora':
            try:
                aurora_url = package_data.pop('url')
                package_data['identifiers'].update({'aurora_package': aurora_url})
            except KeyError:
                pass

        """Move Issue Lab report ID (if it exists) to identifiers"""
        if package_data.get('origin', '') == 'issuelab':
            report_id = package_data['report_id']
            download_name = package_data['download_name']
            package_data['identifiers'].update(
                {
                    'issuelab_report': report_id,
                    'issuelab_download': download_name
                })

        """Move metadata title to title key"""
        if not package_data.get('title'):
            package_data['title'] = package_data['metadata']['title']

        return package_data

    def get_as_ref_id(self, as_uri):
        """Get Ref ID from ArchivesSpace."""
        obj = self.as_client.get(as_uri).json()
        return obj['ref_id']

    def deliver_to_iiif_pipeline(self, package_filepath):
        """Deliver package to digitization services.

        Args:
            package_filepath (str): Filepath of package to upload.
        """
        s3_client = get_client_with_role('s3', self.s3_role_arn)
        s3_client.upload_file(
            package_filepath,
            self.iiif_bucket,
            f"{self.package_id}.tar.gz",
            ExtraArgs={'ContentType': 'application/gzip'})
        logging.debug(f'{self.package_id}.tar.gz uploaded to bucket {self.iiif_bucket}.')

    def get_package_size(self, package_filepath):
        with open(package_filepath, 'rb') as f:
            f.seek(0, os.SEEK_END)
            return f.tell()

    def cleanup_successful_job(self):
        """Remove temporary files created during processing."""
        s3_client = get_client_with_role('s3', self.s3_role_arn)
        s3_client.delete_object(
            Bucket=self.source_bucket,
            Key=f"{self.package_id}.tar.gz")
        logging.debug('Cleanup from successful job completed.')

    def deliver_success_notification(self, package_data, package_size):
        """Send SNS message about successful job.

        Args:
            package_path (pathlib.Path): location of the package binary
            data (dict): data about the package
        """
        client = get_client_with_role('sns', self.sns_role_arn)
        client.publish(
            TopicArn=self.sns_topic,
            MessageGroupId=f'{self.service_name}-{self.package_id}',
            MessageDeduplicationId=f'{self.service_name}-{self.package_id}-success',
            Message=json.dumps(package_data, default=str),
            MessageAttributes={
                'package_id': {
                    'DataType': 'String',
                    'StringValue': self.package_id,
                },
                'size': {
                    'DataType': 'String',
                    'StringValue': str(package_size),
                },
                'service': {
                    'DataType': 'String',
                    'StringValue': self.service_name,
                },
                'outcome': {
                    'DataType': 'String',
                    'StringValue': 'SUCCESS',
                },
                'message': {
                    'DataType': 'String',
                    'StringValue': 'Package successfully discovered and downloaded.',
                },
            })
        logging.debug('Success notification delivered.')

    def deliver_failure_notification(self, exception):
        """Send SNS message about failed job.

        Args:
            package_path (pathlib.Path): location of the package binary
            data (dict): data about the package
            exception (Exception): the exception that was thrown.
        """
        client = get_client_with_role('sns', self.sns_role_arn)
        tb = ''.join(traceback.format_exception(exception)[:-1])
        client.publish(
            TopicArn=self.sns_topic,
            MessageGroupId=f'{self.service_name}-{self.package_id}',
            MessageDeduplicationId=f'{self.service_name}-{self.package_id}-failure',
            Message=tb,
            MessageAttributes={
                'package_id': {
                    'DataType': 'String',
                    'StringValue': self.package_id,
                },
                'service': {
                    'DataType': 'String',
                    'StringValue': self.service_name,
                },
                'outcome': {
                    'DataType': 'String',
                    'StringValue': 'FAILURE',
                },
                'message': {
                    'DataType': 'String',
                    'StringValue': str(exception),
                }
            })
        logging.debug('Failure notification delivered.')


if __name__ == '__main__':
    package_id = os.environ.get('PACKAGE_ID')
    as_baseurl = os.environ.get('AS_BASEURL')
    as_username = os.environ.get('AS_USERNAME')
    as_password = os.environ.get('AS_PASSWORD')
    iiif_bucket = os.environ.get('AWS_IIIF_BUCKET')
    s3_role_arn = os.environ.get('AWS_S3_ROLE_ARN')
    sns_role_arn = os.environ.get('AWS_SNS_ROLE_ARN')
    sns_topic = os.environ.get('AWS_SNS_TOPIC')
    source_bucket = os.environ.get('AWS_SOURCE_BUCKET')
    assembly_bucket = os.environ.get('AWS_ASSEMBLY_BUCKET')
    ebs_path = os.environ.get('EBS_PATH')

    PackageDiscoverer(
        package_id,
        as_baseurl,
        as_username,
        as_password,
        iiif_bucket,
        s3_role_arn,
        sns_role_arn,
        sns_topic,
        source_bucket,
        assembly_bucket,
        ebs_path
    ).run()
