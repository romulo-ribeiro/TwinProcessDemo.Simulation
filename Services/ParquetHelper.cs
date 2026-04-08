using Parquet;

namespace Simulator.Cli.Services;

public class ParquetHelper
{
    private readonly string _datasetPath;

    public ParquetHelper(string datasetPath)
    {
        _datasetPath = datasetPath;    
    }

    public async Task<IReadOnlyList<Dictionary<string, object?>>> ReadRowsAsync(CancellationToken cancellationToken = default)
    {
        using Stream fs = File.OpenRead(_datasetPath);
        using ParquetReader reader = await ParquetReader.CreateAsync(fs);
        using var rowGroupReader = reader.OpenRowGroupReader(0);
        
        var fields = reader.Schema.GetDataFields();

        var columns = await Task.WhenAll(
            fields.Select(async field => new
            {
                field.Name,
                Column = await rowGroupReader.ReadColumnAsync(field)
            }));

        var rowCount = columns[0].Column.Data.Length;

        var rows = Enumerable.Range(0, rowCount)
            .Select(rowIndex => columns.ToDictionary(
                c => c.Name,    
                c => c.Column.Data.GetValue(rowIndex)))
            .ToList();
        
        return rows;
    }

}