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

using FirebirdSql.Data.FirebirdClient;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.Firebird
{
    /// <summary>
    /// RDFFirebirdStoreManager handles initialization of a store backed on Firebird engine
    /// </summary>
    internal class RDFFirebirdStoreManager
    {
        /// <summary>
        /// Connection string from which the manager opens the connections used for schema initialization
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the database addressed by the given connection string
        /// </summary>
        internal RDFFirebirdStoreManager(string connectionString)
        {
            //The connection is opened later so that constructing the manager never touches the database
            _connectionString = connectionString;
        }

        /// <summary>
        /// Creates the database and the Quadruples table when they do not exist yet
        /// </summary>
        internal async Task InitializeDatabaseAndTableAsync()
        {
            //The database file must exist before a connection can be used to look for the table
            await EnsureDatabaseExistsAsync();

            //The table is looked for only once the database is reachable
            await EnsureQuadruplesTableExistsAsync();
        }

        /// <summary>
        /// Creates the database file when the server reports that it does not exist
        /// </summary>
        private async Task EnsureDatabaseExistsAsync()
        {
            try
            {
                //A successful connection proves that the database exists wherever the server lives
#if NET8_0_OR_GREATER
                await
#endif
                using (FbConnection fbConnection = new FbConnection(_connectionString))
                    await fbConnection.OpenAsync();
            }
            catch (FbException ex) when (ex.ErrorCode == 335544344)
            {
                //The error is isc_io_error: the database file does not exist yet and must be created
                FbConnectionStringBuilder connectionBuilder = new FbConnectionStringBuilder(_connectionString);

                //Only a database file on this machine has a folder that can be prepared from here
                if (connectionBuilder.ServerType == FbServerType.Embedded
                     || string.IsNullOrEmpty(connectionBuilder.DataSource)
                     || new[] { "localhost", "127.0.0.1", "::1" }.Contains(connectionBuilder.DataSource, StringComparer.OrdinalIgnoreCase))
                {
                    try
                    {
                        //The server does not create the folder that will host the database file
                        string directory = Path.GetDirectoryName(connectionBuilder.Database);
                        if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
                            Directory.CreateDirectory(directory);
                    }
                    catch (Exception folderEx) when (folderEx is IOException || folderEx is UnauthorizedAccessException)
                    {
                        //A local address may still reach a server with its own file system (e.g. a container):
                        //the folder is then the server's business and its own error, if any, is the one to report
                    }
                }

                //The server creates the missing database file
                await FbConnection.CreateDatabaseAsync(_connectionString);
            }
        }

        /// <summary>
        /// Creates the Quadruples table with its indexes when the database does not have it yet
        /// </summary>
        private async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check so it is disposed even when the creation fails
#if NET8_0_OR_GREATER
            await
#endif
            using (FbConnection fbConnection = new FbConnection(_connectionString))
            {
                //The existence check and the creation both need an open connection
                await fbConnection.OpenAsync();

                //Creating the table only when it is missing keeps the initialization idempotent across store instances
                if (!await TableExistsAsync(fbConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(fbConnection);
            }
        }

        /// <summary>
        /// Checks if a user table with the given name exists in the connected database
        /// </summary>
        private async Task<bool> TableExistsAsync(FbConnection connection, string tableName)
        {
            try
            {
                //The system catalog lists the tables of the database while the system flag filters out the internal ones
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand command = new FbCommand("SELECT COUNT(*) FROM RDB$RELATIONS WHERE RDB$RELATION_NAME = @TableName AND RDB$SYSTEM_FLAG = 0", connection))
                {
                    //Firebird stores unquoted identifiers in upper case
                    command.Parameters.AddWithValue("@TableName", tableName.ToUpperInvariant());

                    //The scalar is the number of tables matching the name
                    object tableCount = await command.ExecuteScalarAsync();

                    //At least one matching table means the schema is already in place
                    return Convert.ToInt32(tableCount) > 0;
                }
            }
            catch
            {
                //A failing probe is read as a missing table so that the creation attempt reports the real error
                return false;
            }
        }

        /// <summary>
        /// Creates the Quadruples table together with the indexes that serve the CSPOL selection patterns
        /// </summary>
        private async Task CreateQuadruplesTableAsync(FbConnection connection)
        {
            //The command is released even when one of the statements fails and leaves the schema half built
#if NET8_0_OR_GREATER
            await
#endif
            using (FbCommand createCommand = new FbCommand("CREATE TABLE Quadruples (QuadrupleID BIGINT NOT NULL PRIMARY KEY, TripleFlavor INTEGER NOT NULL, Context VARCHAR(1000) NOT NULL, ContextID BIGINT NOT NULL, Subject VARCHAR(1000) NOT NULL, SubjectID BIGINT NOT NULL, Predicate VARCHAR(1000) NOT NULL, PredicateID BIGINT NOT NULL, Object VARCHAR(1000) NOT NULL, ObjectID BIGINT NOT NULL)", connection))
            {
                //Building the table with its indexes can outlast the default timeout of the driver
                createCommand.CommandTimeout = 120;

                //The table keeps the RDF terms in the plain columns and their hashes in the ID columns used for lookups:
                //Firebird accepts one DDL statement per execution so the table and each index get their own command text
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE UNIQUE INDEX IDX_QuadrupleID_UNIQUE ON Quadruples(QuadrupleID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_ContextID ON Quadruples(ContextID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_SubjectID ON Quadruples(SubjectID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_PredicateID ON Quadruples(PredicateID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_ObjectID ON Quadruples(ObjectID,TripleFlavor)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_SubjectID_PredicateID ON Quadruples(SubjectID,PredicateID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_SubjectID_ObjectID ON Quadruples(SubjectID,ObjectID,TripleFlavor)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IDX_PredicateID_ObjectID ON Quadruples(PredicateID,ObjectID,TripleFlavor)";
                await createCommand.ExecuteNonQueryAsync();
            }
        }
    }
}