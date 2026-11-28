using System.Runtime.CompilerServices;
using DouglasMQ;
using DouglasMQ.Messages;

// The message contracts moved to DouglasMQ.Abstractions, so a library of commands and events needs only that package.
// These forwards let an assembly compiled against an older DouglasMQ, where they lived, still find them.
[assembly: TypeForwardedTo(typeof(IMessage))]
[assembly: TypeForwardedTo(typeof(IEvent))]
[assembly: TypeForwardedTo(typeof(ICommand))]
[assembly: TypeForwardedTo(typeof(MessageAttribute))]
