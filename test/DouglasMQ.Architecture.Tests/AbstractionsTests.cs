using System;
using System.Linq;
using DouglasMQ.Messages;
using Xunit;

namespace DouglasMQ.Architecture.Tests
{
	/// <summary>
	/// The message contracts live in DouglasMQ.Abstractions, which a library of commands and events can reference without
	/// the rest of DouglasMQ; DouglasMQ forwards them, so code built against an older DouglasMQ still finds them.
	/// </summary>
	public class AbstractionsTests
	{
		public static TheoryData<Type> MessageTypes => new()
		{
			typeof(IMessage),
			typeof(IEvent),
			typeof(ICommand),
			typeof(MessageAttribute),
		};

		[Theory]
		[MemberData(nameof(MessageTypes))]
		public void MessageTypes_LiveInTheAbstractionsAssembly(Type type)
		{
			Assert.Equal("DouglasMQ.Abstractions", type.Assembly.GetName().Name);
		}

		[Theory]
		[MemberData(nameof(MessageTypes))]
		public void DouglasMQ_ForwardsEachMessageType(Type type)
		{
			Assert.Contains(type, typeof(Publisher).Assembly.GetForwardedTypes());
		}

		[Fact]
		public void Abstractions_ReferenceOnlyTheBcl()
		{
			var references = typeof(IMessage).Assembly.GetReferencedAssemblies()
				.Select(reference => reference.Name ?? string.Empty)
				.Where(name => !name.StartsWith("System", StringComparison.Ordinal) && name is not "netstandard" and not "mscorlib")
				.ToList();

			Assert.Empty(references);
		}
	}
}
