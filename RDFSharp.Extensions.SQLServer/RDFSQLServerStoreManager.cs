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

using Microsoft.Data.SqlClient;
using System;
using System.Threading;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.SQLServer
{
    /// <summary>
    /// RDFSQLServerStoreManager handles initialization of a store backed on SQL Server engine
    /// </summary>
    internal class RDFSQLServerStoreManager
    {
        /// <summary>
        /// Connection string from which the manager opens the connection used for schema initialization
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the schema of the database addressed by the given connection string
        /// </summary>
        internal RDFSQLServerStoreManager(string connectionString)
        {
            //The connection is opened later so that constructing the manager never touches the database
            _connectionString = connectionString;
        }

        /// <summary>
        /// Creates the Quadruples table with its indexes when the database does not have it yet
        /// </summary>
        internal async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check so it is disposed even when the creation fails
            using (SqlConnection sqlServerConnection = new SqlConnection(_connectionString))
            {
                //The existence check and the creation both need an open connection
#if NET8_0_OR_GREATER
                await sqlServerConnection.OpenAsync();
#else
                sqlServerConnection.Open();
#endif
                //Creating the table only when it is missing keeps the initialization idempotent across store instances
                if (!await TableExistsAsync(sqlServerConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(sqlServerConnection);
            }
        }

        /// <summary>
        /// Checks if a user table with the given name exists in the connected database
        /// </summary>
        private async Task<bool> TableExistsAsync(SqlConnection sqlServerConnection, string tableName)
        {
            try
            {
                //The catalog view lists the user tables of the database so a count above zero means the table exists
                using (SqlCommand command = new SqlCommand($"SELECT COUNT(*) FROM sys.tables WHERE name='{tableName}' AND type_desc='USER_TABLE'", sqlServerConnection))
                {
                    //The scalar is the number of tables matching the name
#if NET8_0_OR_GREATER
                    object tableCount = await command.ExecuteScalarAsync(CancellationToken.None);
#else
                    object tableCount = command.ExecuteScalar();
#endif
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
        private async Task CreateQuadruplesTableAsync(SqlConnection sqlServerConnection)
        {
            //One batch creates the table together with the indexes that every CSPOL selection pattern relies on
            using (SqlCommand createCommand = new SqlCommand("CREATE TABLE [dbo].[Quadruples] ([QuadrupleID] BIGINT PRIMARY KEY NOT NULL, [TripleFlavor] INTEGER NOT NULL, [Context] NVARCHAR(1000) NOT NULL, [ContextID] BIGINT NOT NULL, [Subject] NVARCHAR(1000) NOT NULL, [SubjectID] BIGINT NOT NULL, [Predicate] NVARCHAR(1000) NOT NULL, [PredicateID] BIGINT NOT NULL, [Object] NVARCHAR(1000) NOT NULL, [ObjectID] BIGINT NOT NULL); CREATE NONCLUSTERED INDEX [IDX_ContextID] ON [dbo].[Quadruples]([ContextID]);CREATE NONCLUSTERED INDEX [IDX_SubjectID] ON [dbo].[Quadruples]([SubjectID]);CREATE NONCLUSTERED INDEX [IDX_PredicateID] ON [dbo].[Quadruples]([PredicateID]);CREATE NONCLUSTERED INDEX [IDX_ObjectID] ON [dbo].[Quadruples]([ObjectID],[TripleFlavor]);CREATE NONCLUSTERED INDEX [IDX_SubjectID_PredicateID] ON [dbo].[Quadruples]([SubjectID],[PredicateID]);CREATE NONCLUSTERED INDEX [IDX_SubjectID_ObjectID] ON [dbo].[Quadruples]([SubjectID],[ObjectID],[TripleFlavor]);CREATE NONCLUSTERED INDEX [IDX_PredicateID_ObjectID] ON [dbo].[Quadruples]([PredicateID],[ObjectID],[TripleFlavor]);", sqlServerConnection))
            {
#if NET8_0_OR_GREATER
                await createCommand.ExecuteNonQueryAsync();
#else
                createCommand.ExecuteNonQuery();
#endif
            }
        }
    }
}
