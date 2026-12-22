using Microsoft.Kiota.Abstractions;
using Microsoft.Extensions.Logging;
using Soenneker.Cloudflare.OpenApiClient;
using Soenneker.Cloudflare.OpenApiClient.Accounts.Item.Storage.Kv.Namespaces.Item.Values.Item;
using Soenneker.Cloudflare.OpenApiClient.Models;
using Soenneker.Cloudflare.Utils.Client.Abstract;
using Soenneker.Cloudflare.Workers.Kv.Abstract;
using Soenneker.Extensions.Task;
using Soenneker.Extensions.ValueTask;
using System;
using System.Collections.Generic;
using System.IO;
using Soenneker.Utils.PooledStringBuilders;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Extensions.Stream;

namespace Soenneker.Cloudflare.Workers.Kv;

/// <inheritdoc cref="ICloudflareWorkersKvUtil" />
public sealed class CloudflareWorkersKvUtil : ICloudflareWorkersKvUtil
{
    private static readonly Action<ILogger, string?, Exception?> _logListNamespacesDebug =
        LoggerMessage.Define<string?>(LogLevel.Debug, default, "Listing KV namespaces for account {AccountId}");

    private static readonly Action<ILogger, string?, Exception?> _logListNamespacesFailed =
        LoggerMessage.Define<string?>(LogLevel.Error, default, "Failed to list KV namespaces for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logCreateNamespace =
        LoggerMessage.Define<string?, string?>(LogLevel.Information, default, "Creating KV namespace {Title} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logCreateNamespaceFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to create KV namespace {Title} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetNamespaceDebug =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "Getting KV namespace {NamespaceId} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetNamespaceFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to get KV namespace {NamespaceId} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, string?, Exception?> _logRenameNamespace =
        LoggerMessage.Define<string?, string?, string?>(LogLevel.Information, default, "Renaming KV namespace {NamespaceId} to {Title} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logRenameNamespaceFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to rename KV namespace {NamespaceId} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logDeleteNamespace =
        LoggerMessage.Define<string?, string?>(LogLevel.Information, default, "Deleting KV namespace {NamespaceId} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logDeleteNamespaceFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to delete KV namespace {NamespaceId} for account {AccountId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetValueDebug =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "Getting KV value for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetValueNotFound =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "KV value for key {KeyName} in namespace {NamespaceId} was not found");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetValueFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to get KV value for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logPutValueDebug =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "Putting KV value for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logPutValueFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to put KV value for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logDeleteKeyDebug =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "Deleting KV key {KeyName} from namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logDeleteKeyNotFound =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "KV key {KeyName} in namespace {NamespaceId} was already absent");

    private static readonly Action<ILogger, string?, string?, Exception?> _logDeleteKeyFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to delete KV key {KeyName} from namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, Exception?> _logListKeysDebug =
        LoggerMessage.Define<string?>(LogLevel.Debug, default, "Listing KV keys in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, Exception?> _logListKeysFailed =
        LoggerMessage.Define<string?>(LogLevel.Error, default, "Failed to list KV keys in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetKeyMetadataDebug =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "Getting KV metadata for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetKeyMetadataNotFound =
        LoggerMessage.Define<string?, string?>(LogLevel.Debug, default, "KV metadata for key {KeyName} in namespace {NamespaceId} was not found");

    private static readonly Action<ILogger, string?, string?, Exception?> _logGetKeyMetadataFailed =
        LoggerMessage.Define<string?, string?>(LogLevel.Error, default, "Failed to get KV metadata for key {KeyName} in namespace {NamespaceId}");

    private static readonly Action<ILogger, int, string?, Exception?> _logBulkGetDebug =
        LoggerMessage.Define<int, string?>(LogLevel.Debug, default, "Bulk getting {Count} KV keys from namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, Exception?> _logBulkGetFailed =
        LoggerMessage.Define<string?>(LogLevel.Error, default, "Failed to bulk get KV keys from namespace {NamespaceId}");

    private static readonly Action<ILogger, int, string?, Exception?> _logBulkPutDebug =
        LoggerMessage.Define<int, string?>(LogLevel.Debug, default, "Bulk putting {Count} KV pairs to namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, Exception?> _logBulkPutFailed =
        LoggerMessage.Define<string?>(LogLevel.Error, default, "Failed to bulk put KV pairs to namespace {NamespaceId}");

    private static readonly Action<ILogger, int, string?, Exception?> _logBulkDeleteDebug =
        LoggerMessage.Define<int, string?>(LogLevel.Debug, default, "Bulk deleting {Count} KV keys from namespace {NamespaceId}");

    private static readonly Action<ILogger, string?, Exception?> _logBulkDeleteFailed =
        LoggerMessage.Define<string?>(LogLevel.Error, default, "Failed to bulk delete KV keys from namespace {NamespaceId}");

    private readonly ICloudflareClientUtil _clientUtil;
    private readonly ILogger<CloudflareWorkersKvUtil> _logger;

    public CloudflareWorkersKvUtil(ICloudflareClientUtil clientUtil, ILogger<CloudflareWorkersKvUtil> logger)
    {
        _clientUtil = clientUtil;
        _logger = logger;
    }

    public async ValueTask<WorkersKvNamespaceListNamespaces200Response?> ListNamespaces(string accountId, string apiKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        _logListNamespacesDebug(_logger, accountId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();

        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces.GetAsync(cancellationToken: cancellationToken)
                               .NoSync();
        }
        catch (Exception ex)
        {
            _logListNamespacesFailed(_logger, accountId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceCreateANamespace200Response?> CreateNamespace(string accountId, string apiKey,
        string title, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(title);
        _logCreateNamespace(_logger, title, accountId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var body = new WorkersKvCreateNamespaceBody { Title = title };

        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces.PostAsync(body, null, cancellationToken)
                               .NoSync();
        }
        catch (Exception ex)
        {
            _logCreateNamespaceFailed(_logger, title, accountId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceGetANamespace200Response?> GetNamespace(string accountId, string apiKey,
        string namespaceId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        _logGetNamespaceDebug(_logger, namespaceId, accountId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].GetAsync(null, cancellationToken)
                               .NoSync();
        }
        catch (Exception ex)
        {
            _logGetNamespaceFailed(_logger, namespaceId, accountId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceRenameANamespace200Response?> RenameNamespace(string accountId, string apiKey,
        string namespaceId, string title, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentException.ThrowIfNullOrEmpty(title);
        _logRenameNamespace(_logger, namespaceId, title, accountId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var body = new WorkersKvCreateRenameNamespaceBody { Title = title };
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId]
                               .PutAsync(body, null, cancellationToken).NoSync();
        }
        catch (Exception ex)
        {
            _logRenameNamespaceFailed(_logger, namespaceId, accountId, ex);
            throw;
        }
    }

    public async ValueTask DeleteNamespace(string accountId, string apiKey, string namespaceId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        _logDeleteNamespace(_logger, namespaceId, accountId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId]
                        .DeleteAsync(cancellationToken: cancellationToken).NoSync();
        }
        catch (Exception ex)
        {
            _logDeleteNamespaceFailed(_logger, namespaceId, accountId, ex);
            throw;
        }
    }

    public async ValueTask<Stream?> GetValue(string accountId, string apiKey, string namespaceId, string keyName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentException.ThrowIfNullOrEmpty(keyName);
        _logGetValueDebug(_logger, keyName, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Values[keyName]
                               .GetAsync(null, cancellationToken).NoSync();
        }
        catch (WorkersKvApiResponseCommonFailure ex) when (ex.ResponseStatusCode == 404)
        {
            _logGetValueNotFound(_logger, keyName, namespaceId, null);
            return null;
        }
        catch (WorkersKvApiResponseCommonFailure ex)
        {
            _logGetValueFailed(_logger, keyName, namespaceId, ex);
            throw CreateFailureException("get", keyName, namespaceId, ex);
        }
        catch (Exception ex)
        {
            _logGetValueFailed(_logger, keyName, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<string?> GetValueAsString(string accountId, string apiKey, string namespaceId,
        string keyName, CancellationToken cancellationToken = default)
    {
        await using Stream? stream =
            await GetValue(accountId, apiKey, namespaceId, keyName, cancellationToken).NoSync();

        if (stream == null)
            return null;

        return await stream.ToStr(false, cancellationToken).NoSync();
    }

    public async ValueTask PutValue(string accountId, string apiKey, string namespaceId, string keyName, string value,
        int? expirationTtlSeconds = null, long? expirationUnixSeconds = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentException.ThrowIfNullOrEmpty(keyName); 
        ArgumentNullException.ThrowIfNull(value);
        _logPutValueDebug(_logger, keyName, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var multipartBody = new MultipartBody();
        multipartBody.AddOrReplacePart("value", "text/plain", value);
        Action<RequestConfiguration<WithKeyNameItemRequestBuilder.WithKeyNameItemRequestBuilderPutQueryParameters>>?
            requestConfig = null;
        if (expirationTtlSeconds.HasValue || expirationUnixSeconds.HasValue)
        {
            requestConfig = config =>
            {
                if (expirationTtlSeconds.HasValue)
                    config.QueryParameters.ExpirationTtl = expirationTtlSeconds.Value;
                if (expirationUnixSeconds.HasValue)
                    config.QueryParameters.Expiration = expirationUnixSeconds.Value;
            };
        }

        try
        {
            await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Values[keyName]
                        .PutAsync(multipartBody, requestConfig, cancellationToken).NoSync();
        }
        catch (WorkersKvApiResponseCommonFailure ex)
        {
            _logPutValueFailed(_logger, keyName, namespaceId, ex);
            throw CreateFailureException("put", keyName, namespaceId, ex);
        }
        catch (Exception ex)
        {
            _logPutValueFailed(_logger, keyName, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask DeleteKey(string accountId, string apiKey, string namespaceId, string keyName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentException.ThrowIfNullOrEmpty(keyName);
        _logDeleteKeyDebug(_logger, keyName, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Values[keyName]
                        .DeleteAsync(cancellationToken: cancellationToken).NoSync();
        }
        catch (WorkersKvApiResponseCommonFailure ex) when (ex.ResponseStatusCode == 404)
        {
            _logDeleteKeyNotFound(_logger, keyName, namespaceId, null);
        }
        catch (WorkersKvApiResponseCommonFailure ex)
        {
            _logDeleteKeyFailed(_logger, keyName, namespaceId, ex);
            throw CreateFailureException("delete", keyName, namespaceId, ex);
        }
        catch (Exception ex)
        {
            _logDeleteKeyFailed(_logger, keyName, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceListANamespaceSKeys200Response?> ListKeys(string accountId, string apiKey,
        string namespaceId, string? prefix = null, int? limit = null, string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        _logListKeysDebug(_logger, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            var builder = client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Keys;

            if (prefix is null && limit is null && cursor is null)
                return await builder.GetAsync(cancellationToken: cancellationToken).NoSync();

            // Keep the captured query values off the unfiltered path.
            {
                var queryPrefix = prefix;
                var queryLimit = limit;
                var queryCursor = cursor;

                return await builder.GetAsync(config =>
                {
                    if (queryPrefix != null)
                        config.QueryParameters.Prefix = queryPrefix;
                    if (queryLimit.HasValue)
                        config.QueryParameters.Limit = queryLimit.Value;
                    if (queryCursor != null)
                        config.QueryParameters.Cursor = queryCursor;
                }, cancellationToken).NoSync();
            }
        }
        catch (Exception ex)
        {
            _logListKeysFailed(_logger, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceReadTheMetadataForAKey200Response?> GetKeyMetadata(string accountId, string apiKey,
        string namespaceId, string keyName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentException.ThrowIfNullOrEmpty(keyName);
        _logGetKeyMetadataDebug(_logger, keyName, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Metadata[keyName]
                               .GetAsync(null, cancellationToken).NoSync();
        }
        catch (WorkersKvApiResponseCommonFailure ex) when (ex.ResponseStatusCode == 404)
        {
            _logGetKeyMetadataNotFound(_logger, keyName, namespaceId, null);
            return null;
        }
        catch (WorkersKvApiResponseCommonFailure ex)
        {
            _logGetKeyMetadataFailed(_logger, keyName, namespaceId, ex);
            throw CreateFailureException("get metadata for", keyName, namespaceId, ex);
        }
        catch (Exception ex)
        {
            _logGetKeyMetadataFailed(_logger, keyName, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceGetMultipleKeyValuePairs200Response?> BulkGet(string accountId, string apiKey,
        string namespaceId, IReadOnlyList<string> keys, bool withMetadata = false,
        WorkersKvNamespaceGetMultipleKeyValuePairsRequestType? type = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count > 100)
            throw new ArgumentException("Maximum 100 keys allowed for bulk get.", nameof(keys));
        _logBulkGetDebug(_logger, keys.Count, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var body = new WorkersKvNamespaceGetMultipleKeyValuePairsRequest
        {
            Keys = new List<string>(keys),
            WithMetadata = withMetadata,
            Type = type
        };
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Bulk.GetPath
                               .PostAsync(body, null, cancellationToken).NoSync();
        }
        catch (Exception ex)
        {
            _logBulkGetFailed(_logger, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceWriteMultipleKeyValuePairs200Response?> BulkPut(string accountId, string apiKey,
        string namespaceId, IReadOnlyList<WorkersKvBulkWriteItem> pairs, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentNullException.ThrowIfNull(pairs);
        if (pairs.Count > 10000)
            throw new ArgumentException("Maximum 10,000 pairs allowed for bulk put.", nameof(pairs));
        _logBulkPutDebug(_logger, pairs.Count, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var body = new List<WorkersKvBulkWriteItem>(pairs);
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Bulk
                               .PutAsync(body, null, cancellationToken).NoSync();
        }
        catch (Exception ex)
        {
            _logBulkPutFailed(_logger, namespaceId, ex);
            throw;
        }
    }

    public async ValueTask<WorkersKvNamespaceDeleteMultipleKeyValuePairs200Response?> BulkDelete(string accountId,
        string apiKey, string namespaceId, IReadOnlyList<string> keys, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(accountId);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count > 10000)
            throw new ArgumentException("Maximum 10,000 keys allowed for bulk delete.", nameof(keys));
        _logBulkDeleteDebug(_logger, keys.Count, namespaceId, null);
        CloudflareOpenApiClient client = await _clientUtil.Get(apiKey, cancellationToken).NoSync();
        var body = new List<string>(keys);
        try
        {
            return await client.Accounts[accountId].Storage.Kv.Namespaces[namespaceId].Bulk.DeletePath
                               .PostAsync(body, null, cancellationToken).NoSync();
        }
        catch (Exception ex)
        {
            _logBulkDeleteFailed(_logger, namespaceId, ex);
            throw;
        }
    }

    private static InvalidOperationException CreateFailureException(string operation, string keyName,
        string namespaceId, WorkersKvApiResponseCommonFailure exception)
    {
        return new InvalidOperationException(
            $"Failed to {operation} KV key {keyName} in namespace {namespaceId}. Status: {exception.ResponseStatusCode}. {GetFailureMessage(exception)}",
            exception);
    }

    private static string GetFailureMessage(WorkersKvApiResponseCommonFailure exception)
    {
        List<WorkersKvMessagesItem>? errors = exception.Errors;

        if (errors == null || errors.Count == 0)
            return exception.Message;

        if (errors.Count == 1)
        {
            WorkersKvMessagesItem error = errors[0];
            if (error.Code is not { } code)
                return error.Message ?? exception.Message;

            return string.IsNullOrWhiteSpace(error.Message) ? code.ToString() : $"{code}: {error.Message}";
        }

        var message = new PooledStringBuilder(stackalloc char[256]);
        try
        {
            for (int i = 0; i < errors.Count; i++)
            {
                if (i != 0)
                    message.Append(';', ' ');

                WorkersKvMessagesItem error = errors[i];
                if (error.Code is { } code)
                {
                    message.Append(code, provider: System.Globalization.CultureInfo.CurrentCulture);
                    if (!string.IsNullOrWhiteSpace(error.Message))
                    {
                        message.Append(':', ' ');
                        message.Append(error.Message);
                    }
                }
                else
                {
                    message.Append(error.Message ?? exception.Message);
                }
            }

            return message.ToString();
        }
        finally
        {
            message.Dispose(clear: true);
        }
    }
}
