/*
   Copyright 2012-2026 Marco De Salvo

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

using Amazon;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.DataModel;
using Amazon.DynamoDBv2.DocumentModel;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.AmazonDynamo
{
    /// <summary>
    /// RDFAmazonDynamoStore represents a RDFStore backed on Amazon DynamoDB service
    /// </summary>
    #if NET8_0_OR_GREATER
    public sealed class RDFAmazonDynamoStore : RDFStore, IDisposable, IAsyncDisposable
    #else
    public sealed class RDFAmazonDynamoStore : RDFStore, IDisposable
    #endif
    {
        #region Properties
        /// <summary>
        /// Count of the Amazon DynamoDB quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the Amazon DynamoDB quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Client of the Amazon DynamoDB service hosting the quadruples table
        /// </summary>
        private AmazonDynamoDBClient Client { get; set; }

        /// <summary>
        /// Context mapping the items of the quadruples table to their entities
        /// </summary>
        private IDynamoDBContext Context { get; set; }

        /// <summary>
        /// Flag indicating that the Amazon DynamoDB store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a local (DynamoDB Local) Amazon DynamoDB store instance
        /// </summary>
        public RDFAmazonDynamoStore() : this("us-east-1", "local", "local", "http://localhost:8000") { }

        /// <summary>
        /// Default-ctor to build an Amazon DynamoDB store instance
        /// </summary>
        public RDFAmazonDynamoStore(string region, string accessKey, string secretKey, string serviceURL=null)
        {
            #region Guards
            //Without a region the client knows neither the AWS service to reach nor how to sign its requests
            if (string.IsNullOrEmpty(region))
                throw new RDFStoreException("Cannot connect to Amazon DynamoDB store because: given \"region\" parameter is null or empty.");

            //Without an access key AWS cannot tell whose requests these are
            if (string.IsNullOrEmpty(accessKey))
                throw new RDFStoreException("Cannot connect to Amazon DynamoDB store because: given \"accessKey\" parameter is null or empty.");

            //Without a secret key the requests cannot be signed
            if (string.IsNullOrEmpty(secretKey))
                throw new RDFStoreException("Cannot connect to Amazon DynamoDB store because: given \"secretKey\" parameter is null or empty.");
            #endregion

            //Provider tag lets the core tell this store apart from any other one
            StoreType = "AMAZON-DYNAMO";

            //The configuration tells the client which DynamoDB service to reach
            AmazonDynamoDBConfig clientConfig = new AmazonDynamoDBConfig();

            //An explicit endpoint (DynamoDB Local, VPC endpoints) wins over the region
            if (!string.IsNullOrEmpty(serviceURL))
            {
                //Requests go straight to the given address instead of the regional AWS service
                clientConfig.ServiceURL = serviceURL;

                //The region only signs the requests sent to that address
                clientConfig.AuthenticationRegion = region;
            }

            //Without an endpoint the region picks the AWS service to talk to
            else
                clientConfig.RegionEndpoint = RegionEndpoint.GetBySystemName(region);

            //The client is thread-safe and meant to be reused: one instance serves every operation of the store
            Client = new AmazonDynamoDBClient(new BasicAWSCredentials(accessKey, secretKey), clientConfig);

            //The context maps items to entities on top of the store's client
            Context = new DynamoDBContextBuilder().WithDynamoDBClient(() => Client).Build();

            //Endpoint and table names are part of the identity hash, so the client must exist before it is computed
            StoreID = RDFModelUtilities.CreateHash(ToString());

            //Dispose reads the flag to release the context and the client only once
            Disposed = false;

            //The table must exist before the first operation: an unreachable or unauthorized service fails here
            try
            {
                //On-demand billing spares the caller from sizing a capacity which depends on the use of the store
                Client.CreateTableAsync(new CreateTableRequest
                {
                    TableName = RDFAmazonDynamoQuadruple.TableName,
                    KeySchema = new List<KeySchemaElement> { new KeySchemaElement(nameof(RDFAmazonDynamoQuadruple.ID), KeyType.HASH) },
                    AttributeDefinitions = new List<AttributeDefinition> { new AttributeDefinition(nameof(RDFAmazonDynamoQuadruple.ID), ScalarAttributeType.N) },
                    BillingMode = BillingMode.PAY_PER_REQUEST
                }).GetAwaiter().GetResult();
            }
            catch (ResourceInUseException)
            {
                //The table was created by earlier sessions: its quadruples are left untouched
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot create Amazon DynamoDB store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Destroys the Amazon DynamoDB store instance
        /// </summary>
        ~RDFAmazonDynamoStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the Amazon DynamoDB store
        /// </summary>
        public override string ToString()
            => $"{base.ToString()}|ENDPOINT={Client.Config.ServiceURL ?? Client.Config.RegionEndpoint?.SystemName};TABLE-NAME={RDFAmazonDynamoQuadruple.TableName}";

        /// <summary>
        /// Disposes the Amazon DynamoDB store instance (IDisposable)
        /// </summary>
        public void Dispose()
        {
            //An explicit disposal releases the context and the client
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Asynchronously disposes the Amazon DynamoDB store (IAsyncDisposable)
        /// </summary>
        ValueTask IAsyncDisposable.DisposeAsync()
        {
            //The release is synchronous: the async contract is served by the same release as Dispose
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
            return ValueTask.CompletedTask;
        }
#endif

        /// <summary>
        /// Disposes the Amazon DynamoDB store instance  (business logic of resources disposal)
        /// </summary>
        private void Dispose(bool disposing)
        {
            //Dispose and the finalizer may both reach this point: the release happens once
            if (Disposed)
                return;

            //The finalizer must not touch managed objects, which the collector may have already reclaimed
            if (disposing)
            {
                //Both belong to the store, which built them from the connection string
                Context.Dispose();
                Context = null;
                Client.Dispose();
                Client = null;
            }

            //Later calls on this instance return right away
            Disposed = true;
        }
        #endregion

        #region Methods

        #region Add
        /// <summary>
        /// Merges the given graph into the store
        /// </summary>
        public override RDFStore MergeGraph(RDFGraph graph)
            => MergeGraphAsync(graph).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously merges the given graph into the store
        /// </summary>
        public override async Task<RDFStore> MergeGraphAsync(RDFGraph graph)
        {
            //The store contract takes a null or empty graph as nothing to merge, not as an error
            if (graph?.TriplesCount > 0)
            {
                try
                {
                    //Every triple of the graph lands in the graph's context
                    RDFContext graphContext = new RDFContext(graph.Context);

                    //The hash key is the quadruple hash: a triple already stored is replaced instead of duplicated
                    IEnumerable<WriteRequest> quadruplePutRequests = graph.Select(triple => new WriteRequest(new PutRequest(
                        Context.ToDocument(new RDFAmazonDynamoQuadruple(new RDFQuadruple(graphContext, triple))).ToAttributeMap())));

                    //DynamoDB accepts at most 25 writes per request: the graph is merged one group at a time
                    foreach (List<WriteRequest> quadruplePutRequestsGroup in SplitWriteRequestsInGroupsOf25(quadruplePutRequests))
                    {
                        //The group is written to the quadruples table in a single request
                        BatchWriteItemResponse putResponse = await Client.BatchWriteItemAsync(new BatchWriteItemRequest {
                            RequestItems = new Dictionary<string, List<WriteRequest>> { { RDFAmazonDynamoQuadruple.TableName, quadruplePutRequestsGroup } } });

                        //Writes left unprocessed by the service mean part of the graph is missing: the merge cannot be reported as done
                        if (putResponse.UnprocessedItems?.Count > 0)
                            throw new Exception("some quadruples were left unprocessed by the service");
                    }
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot insert batch data into Amazon DynamoDB store because: " + ex.Message, ex);
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Adds the given quadruple to the store
        /// </summary>
        public override RDFStore AddQuadruple(RDFQuadruple quadruple)
            => AddQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously adds the given quadruple to the store
        /// </summary>
        public override async Task<RDFStore> AddQuadrupleAsync(RDFQuadruple quadruple)
        {
            //The store contract takes a null quadruple as nothing to add, not as an error
            if (quadruple != null)
            {
                try
                {
                    //The hash key is the quadruple hash: saving an existing quadruple replaces it instead of duplicating it
                    await Context.SaveAsync(new RDFAmazonDynamoQuadruple(quadruple));
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot insert data into Amazon DynamoDB store because: " + ex.Message, ex);
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }
        #endregion

        #region Remove
        /// <summary>
        /// Removes the given quadruple from the store
        /// </summary>
        public override RDFStore RemoveQuadruple(RDFQuadruple quadruple)
            => RemoveQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the given quadruple from the store
        /// </summary>
        public override async Task<RDFStore> RemoveQuadrupleAsync(RDFQuadruple quadruple)
        {
            //The store contract takes a null quadruple as nothing to remove, not as an error
            if (quadruple != null)
            {
                try
                {
                    //The hash key (the quadruple hash) addresses the item directly: a missing item is not an error for the service
                    await Context.DeleteAsync<RDFAmazonDynamoQuadruple>(quadruple.QuadrupleID);
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot delete data from Amazon DynamoDB store because: " + ex.Message, ex);
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Removes the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        public override RDFStore RemoveQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => RemoveQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        public override async Task<RDFStore> RemoveQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal are alternative targets of the same triple: asking for both can match nothing
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            try
            {
                //The items which satisfy the accessors are the quadruples to remove: none given means the whole table
                List<RDFAmazonDynamoQuadruple> quadruples = await Context.ScanAsync<RDFAmazonDynamoQuadruple>(BuildScanConditions(c, s, p, o, l)).GetRemainingAsync();

                //Nothing matched, so the store is already as requested
                if (quadruples.Count > 0)
                {
                    //The hash key of each fetched quadruple is all that its deletion needs
                    IEnumerable<WriteRequest> quadrupleDeleteRequests = quadruples.Select(quadruple => new WriteRequest(new DeleteRequest(
                        new Dictionary<string, AttributeValue> { { nameof(RDFAmazonDynamoQuadruple.ID), new AttributeValue { N = quadruple.ID.ToString(CultureInfo.InvariantCulture) } } })));

                    //DynamoDB accepts at most 25 writes per request: the removal goes one group at a time
                    foreach (List<WriteRequest> quadrupleDeleteRequestsGroup in SplitWriteRequestsInGroupsOf25(quadrupleDeleteRequests))
                    {
                        //The group is deleted from the quadruples table in a single request
                        BatchWriteItemResponse deleteResponse = await Client.BatchWriteItemAsync(new BatchWriteItemRequest {
                            RequestItems = new Dictionary<string, List<WriteRequest>> { { RDFAmazonDynamoQuadruple.TableName, quadrupleDeleteRequestsGroup } } });

                        //Deletions left unprocessed by the service mean part of the quadruples is still there: the removal cannot be reported as done
                        if (deleteResponse.UnprocessedItems?.Count > 0)
                            throw new Exception("some quadruples were left unprocessed by the service");
                    }
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot delete batch data from Amazon DynamoDB store because: " + ex.Message, ex);
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Clears the quadruples of the store
        /// </summary>
        public override void ClearQuadruples()
            => ClearQuadruplesAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously clears the quadruples of the store
        /// </summary>
        public override Task ClearQuadruplesAsync()
            //Every item of the table is a quadruple, so the clear is a removal with no accessors
            => RemoveQuadruplesAsync();
        #endregion

        #region Select
        /// <summary>
        /// Checks if the given quadruple is found in the store
        /// </summary>
        public override bool ContainsQuadruple(RDFQuadruple quadruple)
            => ContainsQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously checks if the given quadruple is found in the store
        /// </summary>
        public override async Task<bool> ContainsQuadrupleAsync(RDFQuadruple quadruple)
        {
            //A null quadruple is never stored, so no request reaches the service
            if (quadruple == null)
                return false;

            try
            {
                //The hash key (the quadruple hash) addresses the item directly: an item found under it means the quadruple is stored
                return await Context.LoadAsync<RDFAmazonDynamoQuadruple>(quadruple.QuadrupleID) != null;
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot read data from Amazon DynamoDB store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c,s,p,o,l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override async Task<List<RDFQuadruple>> SelectQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal are alternative targets of the same triple: asking for both can match nothing
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //Filled only once every page arrived, so a failure midway hands back no partial answer
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            try
            {
                //The items which satisfy the accessors are the quadruples to give back: none given means the whole table
                List<RDFAmazonDynamoQuadruple> quadruples = await Context.ScanAsync<RDFAmazonDynamoQuadruple>(BuildScanConditions(c, s, p, o, l)).GetRemainingAsync();

                //Items are collected as rows so that the core quadruple parser decides by flavor
                //whether the object is a resource or a literal (an IRI-looking literal stays a literal),
                //hence the table has the column order and names that the parser reads from a data reader
                DataTable fetchedQuadruplesTable = new DataTable();
                fetchedQuadruplesTable.Columns.Add("TripleFlavor", typeof(int));
                fetchedQuadruplesTable.Columns.Add("Context", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Subject", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Predicate", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Object", typeof(string));

                //Each item becomes one row, its attributes in the order of the table's columns
                foreach (RDFAmazonDynamoQuadruple quadruple in quadruples)
                    fetchedQuadruplesTable.Rows.Add(quadruple.F, quadruple.C, quadruple.S, quadruple.P, quadruple.O);

                //Quadruples are materialized with the same rules the relational stores apply
                using (DataTableReader fetchedQuadruples = fetchedQuadruplesTable.CreateDataReader())
                {
                    while (fetchedQuadruples.Read())
                        selectedQuadruples.Add(RDFStoreUtilities.ParseQuadruple(fetchedQuadruples));
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot read data from Amazon DynamoDB store because: " + ex.Message, ex);
            }

            //The quadruples which satisfy the accessors, in the order the scan found them
            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the Amazon DynamoDB quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //Any failure of the count is reported as -1 rather than as an exception
            try
            {
                //Pages are summed into this total as they arrive
                long quadruplesCount = 0;

                //The service counts the items of each page by itself, so no term travels back just to be counted
                ScanRequest countRequest = new ScanRequest { TableName = RDFAmazonDynamoQuadruple.TableName, Select = Select.COUNT };
                do
                {
                    //Each page reports how many quadruples it holds and where the next page starts
                    ScanResponse countResponse = await Client.ScanAsync(countRequest);
                    quadruplesCount += countResponse.Count ?? 0;

                    //The next page resumes after the last item of this one: a missing key means the table is over
                    countRequest.ExclusiveStartKey = countResponse.LastEvaluatedKey;
                } while (countRequest.ExclusiveStartKey?.Count > 0);

                //Every page has been counted, so the sum is the size of the store
                return quadruplesCount;
            }
            catch
            {
                //The property contract reports an unreadable count as -1
                return -1L;
            }
        }
        #endregion

        #endregion

        #region Utilities
        /// <summary>
        /// Builds the scan conditions for the given combination of CSPOL accessors
        /// </summary>
        private static List<ScanCondition> BuildScanConditions(RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //The conditions travel as typed values, so RDF terms with quotes (e.g. "O'Brien") never corrupt the filter
            List<ScanCondition> conditions = new List<ScanCondition>();

            //Attribute C holds the context of the quadruple
            if (c != null)
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.C), ScanOperator.Equal, c.ToString()));

            //Attribute S holds the subject of the quadruple
            if (s != null)
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.S), ScanOperator.Equal, s.ToString()));

            //Attribute P holds the predicate of the quadruple
            if (p != null)
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.P), ScanOperator.Equal, p.ToString()));

            //Attribute O holds the object of the quadruple, here a resource
            if (o != null)
            {
                //Resource and literal texts share the same attribute: the flavor keeps a literal from matching a resource
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.O), ScanOperator.Equal, o.ToString()));
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.F), ScanOperator.Equal, (int)RDFModelEnums.RDFTripleFlavors.SPO));
            }

            //Attribute O holds the literal too, since a quadruple has either an object or a literal
            if (l != null)
            {
                //Resource and literal texts share the same attribute: the flavor keeps a resource from matching a literal
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.O), ScanOperator.Equal, l.ToString()));
                conditions.Add(new ScanCondition(nameof(RDFAmazonDynamoQuadruple.F), ScanOperator.Equal, (int)RDFModelEnums.RDFTripleFlavors.SPL));
            }

            //No condition means every quadruple of the table
            return conditions;
        }

        /// <summary>
        /// Splits the given write requests into groups of 25, the most that DynamoDB accepts in a single request
        /// </summary>
        private static IEnumerable<List<WriteRequest>> SplitWriteRequestsInGroupsOf25(IEnumerable<WriteRequest> writeRequests)
        {
            //The group being filled, handed to the caller as soon as it reaches the limit of the service
            List<WriteRequest> writeRequestsGroup = new List<WriteRequest>(25);

            //Each write request joins the group being filled
            foreach (WriteRequest writeRequest in writeRequests)
            {
                writeRequestsGroup.Add(writeRequest);

                //A full group is handed to the caller, which submits it before the next one is prepared
                if (writeRequestsGroup.Count == 25)
                {
                    yield return writeRequestsGroup;

                    //The submitted group is not reused: the next write requests start a fresh one
                    writeRequestsGroup = new List<WriteRequest>(25);
                }
            }

            //The write requests left over after the last full group still have to be submitted
            if (writeRequestsGroup.Count > 0)
                yield return writeRequestsGroup;
        }
        #endregion
    }
}