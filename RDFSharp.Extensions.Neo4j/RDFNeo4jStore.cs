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

using Neo4j.Driver;
using RDFSharp.Model;
using RDFSharp.Query;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.Neo4j
{
    /// <summary>
    /// RDFNeo4jStore represents a RDFStore backed on Neo4j engine
    /// </summary>
#if NET8_0_OR_GREATER
    public sealed class RDFNeo4jStore : RDFStore, IDisposable, IAsyncDisposable
#else
    public sealed class RDFNeo4jStore : RDFStore, IDisposable
#endif
    {
        #region Constants
        /// <summary>
        /// Cypher query that merges rows of SPO quadruples, reusing the subject and object nodes which already exist
        /// </summary>
        private const string MergeSPOQuery = "UNWIND $rows AS row MERGE (s:Resource { uri:row.subj }) MERGE (o:Resource { uri:row.obj }) MERGE (s)-[:Property { uri:row.pred, ctx:row.ctx }]->(o)";

        /// <summary>
        /// Cypher query that merges rows of SPL quadruples, sharing one literal node among the triples carrying the same literal
        /// </summary>
        private const string MergeSPLQuery = "UNWIND $rows AS row MERGE (s:Resource { uri:row.subj }) MERGE (l:Literal { value:row.val }) MERGE (s)-[:Property { uri:row.pred, ctx:row.ctx }]->(l)";

        /// <summary>
        /// Cypher tail that tells whether any relationship matched
        /// </summary>
        private const string ContainsAction = "RETURN COUNT(*) > 0 AS checkExists";

        /// <summary>
        /// Cypher tail that gives each matched relationship as a quadruple row, with the flavor taken from its target node
        /// </summary>
        /// <remarks>Flavors are numbered as RDFTripleFlavors (SPO=1, SPL=2), the object text being a resource's "uri" or a literal's "value".</remarks>
        private const string SelectAction = "WITH s, p, endNode(p) AS t RETURN CASE WHEN t:Literal THEN 2 ELSE 1 END AS flavor, p.ctx AS context, s.uri AS subject, p.uri AS predicate, coalesce(t.uri, t.value) AS object";

        /// <summary>
        /// Cypher tail that deletes the matched relationships and reports the nodes they connected
        /// </summary>
        private const string RemoveAction = "WITH s, p, endNode(p) AS target DELETE p RETURN collect(DISTINCT elementId(s)) + collect(DISTINCT elementId(target)) AS touched";

        /// <summary>
        /// Cypher query that deletes the given nodes when no relationship is left on them
        /// </summary>
        private const string DeleteOrphansQuery = "UNWIND $touched AS nodeId WITH DISTINCT nodeId MATCH (n) WHERE elementId(n) = nodeId AND NOT (n)--() DELETE n";
        #endregion

        #region Properties
        /// <summary>
        /// Count of the Neo4j database quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the Neo4j database quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Driver to handle underlying Neo4j database
        /// </summary>
        private IDriver Driver { get; set; }

        /// <summary>
        /// Information about the Neo4j server the store is connected to
        /// </summary>
        private IServerInfo ServerInfo { get; set; }

        /// <summary>
        /// Name of underlying Neo4j database
        /// </summary>
        private string DatabaseName { get; }

        /// <summary>
        /// Flag indicating that the Neo4j store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a Neo4j store instance with given credentials
        /// </summary>
        public RDFNeo4jStore(string neo4jUri, string neo4jUsername, string neo4jPassword, string databaseName="neo4j")
        {
            #region Guards
            //Without a server address the driver has nowhere to connect
            if (string.IsNullOrEmpty(neo4jUri))
                throw new RDFStoreException("Cannot connect to Neo4j store because: given \"neo4jUri\" parameter is null or empty.");
            //The store authenticates with basic credentials: the user name is half of them
            if (string.IsNullOrEmpty(neo4jUsername))
                throw new RDFStoreException("Cannot connect to Neo4j store because: given \"neo4jUsername\" parameter is null or empty.");
            //The password is the other half of the basic credentials
            if (string.IsNullOrEmpty(neo4jPassword))
                throw new RDFStoreException("Cannot connect to Neo4j store because: given \"neo4jPassword\" parameter is null or empty.");
            #endregion

            //The same token authenticates the driver and its later verification
            IAuthToken token = AuthTokens.Basic(neo4jUsername, neo4jPassword);

            //The driver pools its connections and tolerates concurrent sessions: one instance serves every operation of the store
            Driver = GraphDatabase.Driver(neo4jUri, token);

            //A wrong address or wrong credentials must fail at construction rather than at the first operation
            try
            {
                //Both checks run now so that the failure names the real cause (unreachable server or rejected credentials)
                Driver.VerifyConnectivityAsync().GetAwaiter().GetResult();
                Driver.VerifyAuthenticationAsync(token).GetAwaiter().GetResult();

                //Address, agent and protocol of the server take part in the store identity (see ToString)
                ServerInfo = Driver.GetServerInfoAsync().GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                //The half-built store never reaches the caller, so nobody else could ever release its driver
                Driver.Dispose();

                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot connect to Neo4j store because: " + ex.Message, ex);
            }

            //The database name is part of the store identity, so it must be set before the identity is computed
            DatabaseName = databaseName;

            //Provider tag and identity hash let the core tell this store apart from any other one
            StoreType = "NEO4J";
            StoreID = RDFModelUtilities.CreateHash(ToString());

            //Dispose reads the flag to release the driver only once
            Disposed = false;

            //Indexes on IRIs, predicates and contexts keep the lookups of the store from scanning the whole graph
            InitializeStoreAsync().GetAwaiter().GetResult();
        }

        /// <summary>
        /// Destroys the Neo4j store instance
        /// </summary>
        ~RDFNeo4jStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the Neo4j store
        /// </summary>
        public override string ToString()
            => $"{base.ToString()}|ADDRESS={ServerInfo.Address}|AGENT={ServerInfo.Agent}|PROTOCOL={ServerInfo.ProtocolVersion}|DATABASE={DatabaseName}";

        /// <summary>
        /// Disposes the Neo4j store instance
        /// </summary>
        public void Dispose()
        {
            //An explicit disposal releases the driver
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Asynchronously disposes the Neo4j store (IAsyncDisposable)
        /// </summary>
        async ValueTask IAsyncDisposable.DisposeAsync()
        {
            //A store already disposed has no driver left to close
            if (Driver != null)
            {
                //Closes the pooled connections to the Neo4j server without blocking the caller's thread
                await Driver.DisposeAsync();

                //The closed driver must not be closed a second time by the synchronous release below
                Driver = null;
            }

            //Drops the server details and marks the store as released
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }
#endif

        /// <summary>
        /// Disposes the Neo4j store instance (business logic of resources disposal)
        /// </summary>
        private void Dispose(bool disposing)
        {
            //Dispose and the finalizer may both reach this point: the driver is released once
            if (Disposed)
                return;

            //The finalizer must not touch the driver, which the collector may have already reclaimed
            if (disposing)
            {
                //Closes the pooled connections to the Neo4j server
                Driver?.Dispose();

                //A disposed store keeps no reference to the closed driver or to the server details
                Driver = null;
                ServerInfo = null;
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
            //The store contract takes a null graph as nothing to merge, not as an error
            if (graph != null)
            {
                //Every triple of the graph lands in the graph's context
                string graphContext = new RDFContext(graph.Context).ToString();

                //Resources and literals are merged into nodes with different labels, so each flavor has its own rows
                List<Dictionary<string, object>> spoRows = new List<Dictionary<string, object>>();
                List<Dictionary<string, object>> splRows = new List<Dictionary<string, object>>();

                //Each triple becomes one row of its flavor, all of them under the graph's context
                foreach (RDFTriple triple in graph)
                    AddMergeRow(spoRows, splRows, triple.TripleFlavor, graphContext, triple.Subject, triple.Predicate, triple.Object);

                //An empty graph needs no session at all
                if (spoRows.Count > 0 || splRows.Count > 0)
                    await MergeRowsAsync(spoRows, splRows);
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
                //A single quadruple is a one-row merge, so it goes through the same queries as a graph
                List<Dictionary<string, object>> spoRows = new List<Dictionary<string, object>>();
                List<Dictionary<string, object>> splRows = new List<Dictionary<string, object>>();
                AddMergeRow(spoRows, splRows, quadruple.TripleFlavor, quadruple.Context.ToString(), quadruple.Subject, quadruple.Predicate, quadruple.Object);

                //The merge queries make the add idempotent: an existing quadruple is not duplicated
                await MergeRowsAsync(spoRows, splRows);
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
                //A quadruple is the CSPOL combination with every accessor given: its object is a resource or a literal by flavor
                await RemoveQuadruplesAsync((RDFContext)quadruple.Context, (RDFResource)quadruple.Subject, (RDFResource)quadruple.Predicate,
                    quadruple.Object as RDFResource, quadruple.Object as RDFLiteral);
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

            //Without any accessor every quadruple matches: that is a clear of the store's own nodes
            if (c == null && s == null && p == null && o == null && l == null)
            {
                //The dedicated clear spares the match query on the whole graph
                await ClearQuadruplesAsync();

                //The store itself is handed back so that calls can be chained
                return this;
            }

            //The matched relationships are deleted and the nodes they connected are reported for the orphan check
            (string query, Dictionary<string, object> parameters) neo4jQuery = BuildCypherMatchQuery(RemoveAction, c, s, p, o, l);

            //The session works on the store's database and goes back to the driver's pool at the end of the removal
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //Relationship deletion and orphan cleanup commit together or not at all
                    await neo4jSession.ExecuteWriteAsync(
                        async tx =>
                        {
                            //Deleting the relationships may leave subjects and objects without any triple:
                            //the single record of the removal lists the nodes it detached
                            IResultCursor removeCursor = await tx.RunAsync(neo4jQuery.query, neo4jQuery.parameters);
                            IRecord removeRecord = await removeCursor.SingleAsync();
                            List<string> touchedNodeIds = removeRecord["touched"].As<List<string>>();

                            //Nodes left without relationships no longer represent any RDF term of the store,
                            //so they go in the same transaction (nothing removed means no orphan to look for)
                            if (touchedNodeIds.Count > 0)
                            {
                                await tx.RunAsync(DeleteOrphansQuery, new { touched = touchedNodeIds });
                            }
                        });
                    await neo4jSession.CloseAsync();
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot remove data from Neo4j store because: " + ex.Message, ex);
                }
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
        public override async Task ClearQuadruplesAsync()
        {
            //The session works on the store's database and goes back to the driver's pool at the end of the clear
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //Only the nodes owned by the store are deleted: the database may host other data
                    await neo4jSession.ExecuteWriteAsync(
                        async tx => await tx.RunAsync("MATCH (n) WHERE n:Resource OR n:Literal DETACH DELETE n", null));
                    await neo4jSession.CloseAsync();
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot remove data from Neo4j store because: " + ex.Message, ex);
                }
            }
        }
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
            //A null quadruple is never stored, so no request reaches the server
            if (quadruple == null)
                return false;

            //A quadruple is the CSPOL combination with every accessor given: its object is a resource or a literal by flavor
            (string query, Dictionary<string, object> parameters) containsQuery = BuildCypherMatchQuery(ContainsAction, (RDFContext)quadruple.Context,
                (RDFResource)quadruple.Subject, (RDFResource)quadruple.Predicate, quadruple.Object as RDFResource, quadruple.Object as RDFLiteral);

            //The session works on the store's database and goes back to the driver's pool at the end of the lookup
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //The lookup only reads: the driver may safely retry it on transient failures
                    bool quadrupleFound = await neo4jSession.ExecuteReadAsync(
                        async tx =>
                        {
                            //Every term travels as a parameter, since RDF terms can contain quotes
                            IResultCursor containsCursor = await tx.RunAsync(containsQuery.query, containsQuery.parameters);

                            //The aggregate always yields exactly one record
                            IRecord containsRecord = await containsCursor.SingleAsync();
                            return containsRecord.Get<bool>("checkExists");
                        });
                    await neo4jSession.CloseAsync();

                    return quadrupleFound;
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot read data from Neo4j store because: " + ex.Message, ex);
                }
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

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

            //Filled only once every match arrived, so a failure midway hands back no partial answer
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            //One query covers every CSPOL combination: an object or literal accessor narrows the target node,
            //otherwise both flavors match and each row tells its own flavor from the target node's label
            (string query, Dictionary<string, object> parameters) selectQuery = BuildCypherMatchQuery(SelectAction, c, s, p, o, l);

            //The session works on the store's database and goes back to the driver's pool at the end of the selection
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //Rows are parsed by the core quadruple parser, which reads the object by flavor (an IRI-looking literal stays a literal)
                    //so the table has the column order and names that the parser reads from a data reader
                    DataTable fetchedQuadruplesTable = new DataTable();
                    fetchedQuadruplesTable.Columns.Add("TripleFlavor", typeof(int));
                    fetchedQuadruplesTable.Columns.Add("Context", typeof(string));
                    fetchedQuadruplesTable.Columns.Add("Subject", typeof(string));
                    fetchedQuadruplesTable.Columns.Add("Predicate", typeof(string));
                    fetchedQuadruplesTable.Columns.Add("Object", typeof(string));

                    //The rows are taken only from the read attempt which succeeded, since the driver may retry it
                    List<object[]> fetchedRows = await neo4jSession.ExecuteReadAsync(
                        async tx =>
                        {
                            //Each attempt starts from no rows, so a failed attempt leaves nothing behind
                            List<object[]> attemptRows = new List<object[]>();

                            //Matches are streamed one record at a time, each one being a quadruple of the store
                            IResultCursor queryResult = await tx.RunAsync(selectQuery.query, selectQuery.parameters);
                            while (await queryResult.FetchAsync())
                            {
                                //Same column order as the fetched quadruples table: the flavor tells the parser how to read the object
                                attemptRows.Add(new object[]
                                {
                                    queryResult.Current.Get<int>("flavor"),
                                    queryResult.Current.Get<string>("context"),
                                    queryResult.Current.Get<string>("subject"),
                                    queryResult.Current.Get<string>("predicate"),
                                    queryResult.Current.Get<string>("object")
                                });
                            }

                            return attemptRows;
                        });

                    //Every fetched record becomes one row of the table that the parser reads
                    foreach (object[] fetchedRow in fetchedRows)
                        fetchedQuadruplesTable.Rows.Add(fetchedRow);

                    //Quadruples are materialized with the same rules the relational stores apply
                    using (DataTableReader fetchedQuadruples = fetchedQuadruplesTable.CreateDataReader())
                    {
                        while (fetchedQuadruples.Read())
                            selectedQuadruples.Add(RDFStoreUtilities.ParseQuadruple(fetchedQuadruples));
                    }

                    await neo4jSession.CloseAsync();
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot read data from Neo4j store because: " + ex.Message, ex);
                }
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the Neo4j database quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //The session works on the store's database and goes back to the driver's pool at the end of the count
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                //Any failure of the count is reported as -1 rather than as an exception
                try
                {
                    long quadruplesCount = 0;

                    //The count only reads: the driver may safely retry it on transient failures
                    await neo4jSession.ExecuteReadAsync(
                        async tx =>
                        {
                            //Each triple is one Property relationship leaving a Resource node
                            IResultCursor countResult = await tx.RunAsync(
                                "MATCH (s:Resource)-[p:Property]->() RETURN (COUNT(*)) AS quadruplesCount", null);

                            //The aggregate always yields exactly one record
                            IRecord countRecord = await countResult.SingleAsync();
                            quadruplesCount = countRecord.Get<long>("quadruplesCount");
                        });
                    await neo4jSession.CloseAsync();

                    return quadruplesCount;
                }
                catch
                {
                    //The session is released on failure too
                    await neo4jSession.CloseAsync();

                    //The property contract reports an unreadable count as -1
                    return -1;
                }
            }
        }
        #endregion

        #region Helpers
        /// <summary>
        /// Adds the row of a quadruple to the rows of its flavor, in the shape the merge queries read
        /// </summary>
        private static void AddMergeRow(List<Dictionary<string, object>> spoRows, List<Dictionary<string, object>> splRows,
            RDFModelEnums.RDFTripleFlavors flavor, string context, RDFPatternMember subject, RDFPatternMember predicate, RDFPatternMember obj)
        {
            //Subject, predicate and context are read alike by both merge queries
            Dictionary<string, object> row = new Dictionary<string, object>
            {
                { "subj", subject.ToString() },
                { "pred", predicate.ToString() },
                { "ctx", context }
            };

            //A resource object is matched by its IRI on a Resource node
            if (flavor == RDFModelEnums.RDFTripleFlavors.SPO)
            {
                row["obj"] = obj.ToString();
                spoRows.Add(row);
            }
            //A literal object is matched by its text on a Literal node
            else
            {
                row["val"] = obj.ToString();
                splRows.Add(row);
            }
        }

        /// <summary>
        /// Merges the given rows into the store within a single transaction
        /// </summary>
        private async Task MergeRowsAsync(List<Dictionary<string, object>> spoRows, List<Dictionary<string, object>> splRows)
        {
            //The session works on the store's database and goes back to the driver's pool at the end of the merge
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //Both flavors go through one transaction, so a failure leaves the store as it was
                    await neo4jSession.ExecuteWriteAsync(
                        async tx =>
                        {
                            //Resource objects first, then literal objects: the two queries touch disjoint node labels
                            await MergeRowsInChunksAsync(tx, MergeSPOQuery, spoRows);
                            await MergeRowsInChunksAsync(tx, MergeSPLQuery, splRows);
                        });
                    await neo4jSession.CloseAsync();
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot insert data into Neo4j store because: " + ex.Message, ex);
                }
            }
        }

        /// <summary>
        /// Merges the given rows into the store with one query per chunk
        /// </summary>
        private static async Task MergeRowsInChunksAsync(IAsyncQueryRunner tx, string mergeQuery, List<Dictionary<string, object>> rows)
        {
            //Chunks keep the size of each query parameter bounded on large graphs
            const int rowsPerChunk = 10000;

            //Rows are walked chunk by chunk, an empty list running no query at all
            for (int offset = 0; offset < rows.Count; offset += rowsPerChunk)
            {
                //The last chunk may be shorter than the others
                List<Dictionary<string, object>> chunk = rows.GetRange(offset, Math.Min(rowsPerChunk, rows.Count - offset));

                //The UNWIND query merges every row of the chunk in one round trip
                IResultCursor mergeCursor = await tx.RunAsync(mergeQuery, new { rows = chunk });

                //The cursor is drained so that the chunk is fully applied before the next one starts
                await mergeCursor.ConsumeAsync();
            }
        }

        /// <summary>
        /// Builds a parameterized Cypher MATCH query from the given CSPOL combination
        /// </summary>
        private static (string query, Dictionary<string, object> parameters) BuildCypherMatchQuery(string action, RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //Every given accessor travels as a parameter, since RDF terms can contain quotes
            Dictionary<string, object> parameters = new Dictionary<string, object>();

            //The subject is always a resource node
            string subjectPart;
            if (s != null)
            {
                //A given subject pins the source node by IRI
                subjectPart = "(s:Resource { uri:$subj })";
                parameters["subj"] = s.ToString();
            }
            else
            {
                //Any resource can be the source
                subjectPart = "(s:Resource)";
            }

            //Predicate and context are properties of the relationship: only the given ones narrow the match
            List<string> relationshipProperties = new List<string>();
            if (p != null)
            {
                //The predicate IRI is stored on the relationship
                relationshipProperties.Add("uri:$pred");
                parameters["pred"] = p.ToString();
            }
            if (c != null)
            {
                //The context is stored on the relationship
                relationshipProperties.Add("ctx:$ctx");
                parameters["ctx"] = c.ToString();
            }

            //Without predicate and context every Property relationship matches
            string relationshipPart = relationshipProperties.Count > 0
                ? $"[p:Property {{ {string.Join(", ", relationshipProperties)} }}]"
                : "[p:Property]";

            //The object is a resource node and the literal is a literal node: both left out means any target
            string targetPart;
            if (o != null)
            {
                //A given object pins a Resource node by IRI
                targetPart = "(o:Resource { uri:$obj })";
                parameters["obj"] = o.ToString();
            }
            else if (l != null)
            {
                //A given literal pins a Literal node by text
                targetPart = "(l:Literal { value:$val })";
                parameters["val"] = l.ToString();
            }
            else
            {
                //Any target: the action tells the flavor from the node reached
                targetPart = "()";
            }

            //The action tail decides whether the matched relationships are returned or deleted
            string query = $"MATCH {subjectPart}-{relationshipPart}->{targetPart} {action}";
            return (query, parameters);
        }
        #endregion

        #region Diagnostics
        /// <summary>
        /// Initializes the underlying Neo4j database
        /// </summary>
        private async Task InitializeStoreAsync()
        {
            //The session works on the store's database and goes back to the driver's pool at the end of the preparation
#if NET8_0_OR_GREATER
            await
#endif
            using (IAsyncSession neo4jSession = Driver.AsyncSession(ssn => ssn.WithDatabase(DatabaseName)))
            {
                try
                {
                    //The indexes cover IRI, predicate, context and literal lookups; IF NOT EXISTS keeps the preparation repeatable
                    await neo4jSession.ExecuteWriteAsync(
                        async tx =>
                        {
                            await tx.RunAsync("CREATE INDEX resIdx  IF NOT EXISTS FOR (r:Resource)        ON (r.uri) OPTIONS {}", null);
                            await tx.RunAsync("CREATE INDEX propIdx IF NOT EXISTS FOR ()-[p:Property]->() ON (p.uri) OPTIONS {}", null);
                            await tx.RunAsync("CREATE INDEX ctxIdx  IF NOT EXISTS FOR ()-[p:Property]->() ON (p.ctx) OPTIONS {}", null);
                            await tx.RunAsync("CREATE INDEX litIdx  IF NOT EXISTS FOR (l:Literal)         ON (l.value) OPTIONS {}", null);
                        });
                    await neo4jSession.CloseAsync();
                }
                catch (Exception ex)
                {
                    //The session is released on failure too, then the cause is reported as a store error
                    await neo4jSession.CloseAsync();

                    throw new RDFStoreException("Cannot prepare Neo4j store because: " + ex.Message, ex);
                }
            }
        }
        #endregion

        #endregion
    }
}