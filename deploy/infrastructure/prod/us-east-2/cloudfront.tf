locals {
  direct_sf_cid_contact_origin_id    = "${local.environment_name}_${local.region}_direct_sf"
  direct_sf2_cid_contact_origin_id   = "${local.environment_name}_${local.region}_direct_sf2"
  direct_chic1_cid_contact_origin_id = "${local.environment_name}_${local.region}_direct_chic1"
  direct_amst1_cid_contact_origin_id = "${local.environment_name}_${local.region}_direct_amst1"
  # The CAR mirror's R2 bucket on Cloudflare (ipni/terraform-deployments,
  # cloudflare/ipni.io-public-utilities/carmirror.tf).
  carmirror_r2_origin_id = "${local.environment_name}_${local.region}_carmirror_r2"

  # Every behaviour, /sync/status and metering included, but carmirror, which
  # only sf serves. sf and sf2 will be decommissioned. To move cid.contact to
  # amst1, set this to direct_amst1_cid_contact_origin_id and apply; amst1
  # must then serve /metering/providers too (ipni/infra#352 is chic1 only).
  primary_origin_id = local.direct_chic1_cid_contact_origin_id
  primary_domain    = "cid.contact"
  cdn_subdomain     = "cdn"
  cf_log_bucket     = "${local.environment_name}-${local.region}-cf-log"
}

resource "aws_s3_bucket" "cf_logs" {
  bucket = local.cf_log_bucket
}

resource "aws_s3_bucket_acl" "cf_logs_acl" {
  bucket = aws_s3_bucket.cf_logs.id
  acl    = "private"
}

resource "aws_cloudfront_distribution" "cdn" {
  enabled = true

  aliases = [
    "${local.cdn_subdomain}.${aws_route53_zone.prod_external.name}",
    "infra.${local.primary_domain}",
    "${local.primary_domain}",
  ]
  price_class = "PriceClass_All"

  # Disable Event logs on CloudFront. 
  # The commented out HCL below is left to re-enable logs as needed. The S3 bucket with data is left
  # to store the logs in the time-being as it is being used for diagnostics and cross team collaboration.
  #
  # TODO: Remove logging_config entirely and delete the associated S3 once no longer needed.
  #
  #  logging_config {
  #    include_cookies = false
  #    bucket          = aws_s3_bucket.cf_logs.bucket_domain_name
  #    prefix          = "${local.environment_name}_${local.region}"
  #  }


  # sf - direct origin
  origin {
    domain_name = "sf.${local.primary_domain}"
    origin_id   = local.direct_sf_cid_contact_origin_id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      # TLSv1.2 is the highest CloudFront accepts here: there is no TLSv1.3
      # value for origins.
      origin_ssl_protocols = ["TLSv1.2"]
    }
    origin_shield {
      enabled              = true
      origin_shield_region = local.region
    }
  }

  # sf2 - direct origin
  origin {
    domain_name = "sf2.${local.primary_domain}"
    origin_id   = local.direct_sf2_cid_contact_origin_id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      # TLSv1.2 is the highest CloudFront accepts here: there is no TLSv1.3
      # value for origins.
      origin_ssl_protocols = ["TLSv1.2"]
    }
    origin_shield {
      enabled              = true
      origin_shield_region = local.region
    }
  }

  # chic1 - direct origin, the primary
  origin {
    domain_name = "chic1.${local.primary_domain}"
    origin_id   = local.direct_chic1_cid_contact_origin_id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      # TLSv1.2 is the highest CloudFront accepts here: there is no TLSv1.3
      # value for origins.
      origin_ssl_protocols = ["TLSv1.2"]
    }
    origin_shield {
      enabled              = true
      origin_shield_region = local.region
    }
  }

  # The CAR mirror in R2, public and read-only at carmirror.ipni.io. Its keys
  # are <file> at the top of the bucket, so the carmirror behaviours strip
  # /carmirror with the carmirror_path function. No origin shield: Cloudflare
  # is in front of the bucket already.
  origin {
    domain_name = "carmirror.ipni.io"
    origin_id   = local.carmirror_r2_origin_id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
  }

  # amst1 - direct origin, standby: no behaviour uses it
  origin {
    domain_name = "amst1.${local.primary_domain}"
    origin_id   = local.direct_amst1_cid_contact_origin_id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      # TLSv1.2 is the highest CloudFront accepts here: there is no TLSv1.3
      # value for origins.
      origin_ssl_protocols = ["TLSv1.2"]
    }
    origin_shield {
      enabled              = true
      origin_shield_region = local.region
    }
  }

  custom_error_response {
    error_code = 404
    # At most the shortest s-maxage the origin sends, so it is kept.
    error_caching_min_ttl = 1080
    response_code         = 0
  }

  default_cache_behavior {
    # We need to allow GET and PUT. CloudFront does not support configuring allowed methods selectively.
    # Hence the complete method list.
    allowed_methods  = ["GET", "HEAD", "OPTIONS", "PUT", "DELETE", "PATCH", "POST"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id

    forwarded_values {
      query_string = false

      cookies {
        forward = "none"
      }
    }
    compress               = true
    viewer_protocol_policy = "redirect-to-https"
    min_ttl                = 1200
    default_ttl            = 7200
    max_ttl                = 86400
  }

  ordered_cache_behavior {
    path_pattern = "multihash/*"
    # CloudFront does not support configuring allowed methods selectively.
    # Hence the complete method list.
    allowed_methods  = ["GET", "HEAD", "OPTIONS", "PUT", "DELETE", "PATCH", "POST"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.lookup.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern     = "cid/*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.lookup.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern     = "/sync/status*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.no_cache.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern     = "providers"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.providers.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  # Exact "providers" does not match /providers/{peerID}; without this those
  # requests use default_ttl 7200s.
  ordered_cache_behavior {
    path_pattern     = "providers/*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.providers.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern = "ingest/*"
    # CloudFront does not support configuring allowed methods selectively.
    # Hence the complete method list.
    allowed_methods  = ["GET", "HEAD", "OPTIONS", "PUT", "DELETE", "PATCH", "POST"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    forwarded_values {
      query_string = false
      cookies {
        forward = "none"
      }
    }
    compress               = true
    viewer_protocol_policy = "redirect-to-https"
    min_ttl                = 1200
    default_ttl            = 7200
    max_ttl                = 86400
  }

  ordered_cache_behavior {
    path_pattern     = "/routing/v1/*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.delegated_routing.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern     = "/ipni/v0/sample/*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    forwarded_values {
      query_string = true
      query_string_cache_keys = [
        # See: https://github.com/ipni/specs/blob/main/IPNI_MH_SAMPLING.md#api
        "beacon",
        "federation_epoch",
        "max",
      ]
      cookies {
        forward = "none"
      }
    }
    compress               = true
    viewer_protocol_policy = "redirect-to-https"
    min_ttl                = 1200
    default_ttl            = 7200
    max_ttl                = 86400
  }

  # Appended so existing ordered_cache_behavior indexes stay put.
  # Served from R2, which indexerschic1 writes to, instead of sf, which is
  # being taken out of service. TTL matches default_cache_behavior: publisher
  # .head files are overwritten as the chain advances, so this cannot be
  # year-long. 404s still use the distribution custom_error_response (20m).
  # R2's public domain has no listing, so ?list requests get no listing.
  ordered_cache_behavior {
    path_pattern     = "carmirror"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.carmirror_r2_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.carmirror.id

    function_association {
      event_type   = "viewer-request"
      function_arn = aws_cloudfront_function.carmirror_path.arn
    }

    compress               = false
    viewer_protocol_policy = "redirect-to-https"
  }

  ordered_cache_behavior {
    path_pattern     = "carmirror/*"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.carmirror_r2_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.carmirror.id

    function_association {
      event_type   = "viewer-request"
      function_arn = aws_cloudfront_function.carmirror_path.arn
    }

    compress               = false
    viewer_protocol_policy = "redirect-to-https"
  }

  # Appended so existing ordered_cache_behavior indexes stay put. The metering
  # report is read from the primary origin's admin API, where its ingress
  # routes only GET and HEAD of this path (ipni/infra#352 for chic1). It
  # changes once per metering scan, so the providers TTL is enough.
  ordered_cache_behavior {
    path_pattern     = "metering/providers"
    allowed_methods  = ["GET", "HEAD", "OPTIONS"]
    cached_methods   = ["GET", "HEAD", "OPTIONS"]
    target_origin_id = local.primary_origin_id
    cache_policy_id  = aws_cloudfront_cache_policy.providers.id

    compress               = true
    viewer_protocol_policy = "redirect-to-https"
  }

  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }
  viewer_certificate {
    acm_certificate_arn = module.cid_contact_cert.acm_certificate_arn
    ssl_support_method  = "sni-only"
  }
}

resource "aws_cloudfront_cache_policy" "no_cache" {
  name        = "no_cache"
  min_ttl     = 0
  default_ttl = 0
  max_ttl     = 0

  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config {
      cookie_behavior = "none"
    }
    headers_config {
      header_behavior = "none"
    }
    query_strings_config {
      query_string_behavior = "none"
    }
  }
}

resource "aws_cloudfront_cache_policy" "providers" {
  name        = "providers"
  min_ttl     = 300
  default_ttl = 300
  max_ttl     = 300

  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config {
      cookie_behavior = "none"
    }
    headers_config {
      header_behavior = "none"
    }
    query_strings_config {
      query_string_behavior = "none"
    }

    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
  }
}

# cid.contact/carmirror/<file> is <file> at the top of the R2 bucket, so drop
# the /carmirror prefix before the request goes to the origin. cloudfront-js-1.0
# because the pinned AWS provider (5.2.0) predates 2.0.
resource "aws_cloudfront_function" "carmirror_path" {
  name    = "carmirror-path"
  runtime = "cloudfront-js-1.0"
  comment = "Strip /carmirror for the CAR mirror in R2"
  publish = true
  code    = <<-EOT
    function handler(event) {
      var request = event.request;
      var uri = request.uri;
      if (uri.indexOf('/carmirror/') === 0) {
        request.uri = uri.substring('/carmirror'.length);
      } else if (uri === '/carmirror') {
        request.uri = '/';
      }
      return request;
    }
  EOT
}

resource "aws_cloudfront_cache_policy" "carmirror" {
  name        = "carmirror"
  min_ttl     = 1200
  default_ttl = 7200
  max_ttl     = 86400

  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config {
      cookie_behavior = "none"
    }
    headers_config {
      header_behavior = "none"
    }
    query_strings_config {
      # filestore HTTP list API (see filestore/http.go). Object GETs have none.
      query_string_behavior = "whitelist"
      query_strings {
        items = ["list", "path", "recursive"]
      }
    }

    # Objects are already gzip CARs; do not vary the cache on Accept-Encoding.
    enable_accept_encoding_brotli = false
    enable_accept_encoding_gzip   = false
  }
}

resource "aws_cloudfront_cache_policy" "lookup" {
  name = "lookup"

  # We have to set non-zero TTL values because otherwise CloudFront won't let 
  # the query strings settings to be configured.
  # min_ttl is at most the shortest s-maxage the origin sends, so it is kept.
  min_ttl     = 1080
  default_ttl = 7200
  max_ttl     = 86400

  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config {
      cookie_behavior = "none"
    }
    headers_config {
      header_behavior = "whitelist"
      headers {
        items = ["Accept"]
      }
    }
    query_strings_config {
      query_string_behavior = "whitelist"
      query_strings {
        items = ["cascade"]
      }
    }

    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
  }
}

resource "aws_cloudfront_cache_policy" "delegated_routing" {
  name = "delegated_routing"

  # min_ttl is at most the shortest s-maxage the origin sends, so it is kept.
  min_ttl     = 1080
  default_ttl = 7200
  max_ttl     = 86400

  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config {
      cookie_behavior = "none"
    }
    headers_config {
      header_behavior = "whitelist"
      headers {
        items = ["Accept"]
      }
    }
    query_strings_config {
      query_string_behavior = "whitelist"
      query_strings {
        items = [
          # See: https://specs.ipfs.tech/routing/http-routing-v1/#content-routing-api
          "filter-addrs",
          "filter-protocols",
        ]
      }
    }

    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
  }
}

provider "aws" {
  alias  = "use1"
  region = "us-east-1"
}

module "records" {
  source  = "registry.terraform.io/terraform-aws-modules/route53/aws//modules/records"
  version = "2.10.2"

  zone_id = aws_route53_zone.prod_external.zone_id

  records = [
    {
      name = local.cdn_subdomain
      type = "A"
      alias = {
        name    = aws_cloudfront_distribution.cdn.domain_name
        zone_id = aws_cloudfront_distribution.cdn.hosted_zone_id
      }
    },
  ]
}

module "cid_contact_cert" {
  source  = "registry.terraform.io/terraform-aws-modules/acm/aws"
  version = "4.3.2"

  #  Certificate must be in us-east-1 as dictated by CloudFront
  providers = {
    aws = aws.use1
  }

  domain_name = "cid.contact"

  # Validation is done manually by creating CNAME records on cloudflare, since nameserver for this
  # domain is managed externally from AWS via cloudflare nameservers.
  validate_certificate = false

  subject_alternative_names = [
    "*.prod.cid.contact",
    "*.infra.cid.contact",
    "*.cid.contact",
  ]

  tags = local.tags
}
