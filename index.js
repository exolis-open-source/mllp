var net = require('net');
var hl7 = require('hl7');
var util = require('util');
var EventEmitter = require('events').EventEmitter;

//The header is a vertical tab character <VT> its hex value is 0x0b.
//The trailer is a field separator character <FS> (hex 0x1c) immediately followed by a carriage return <CR> (hex 0x0d)

var VT = String.fromCharCode(0x0b);
var FS = String.fromCharCode(0x1c);
var CR = String.fromCharCode(0x0d);

/**
 * @constructor MLLPServer
 * @param {string} host a resolvable hostname or IP Address
 * @param {integer} port a valid free port for the server to listen on.
 * @param {string} encoding encoding to use (default: utf8)
 * @param {function} logger logger function
 *
 * @fires MLLPServer#hl7
 *
 * @example
 * var server = new MLLPServer('hl7server.mydomain', 3333, 'utf8', console.log);
 *
 * server.on('hl7', function(message) {
 *  console.log("Message: " + message);
 *  // INSERT Unmarshalling or Processing here
 * });
 *
 * @example
 * <caption>An ACK is sent back to the server</caption>
 *  MSH|^~\&|SOMELAB|SOMELAB|SOMELAB|SOMELAB|20080511103530||ORU^R01|Q335939501T337311002|P|2.3|||
 *  MSA|AA|Q335939501T337311002
 *
 */
function MLLPServer(host, port, encoding, logger) {

    var self = this;
    var HOST = host || '127.0.0.1';
    var PORT = port || 6969;
    var ENCODING = encoding || 'utf8';
    logger = logger || console.log;

    var Server = net.createServer(function (sock) {

        logger('CONNECTED: ' + sock.remoteAddress + ':' + sock.remotePort);

        // entre toutes les connexions simultanées ce qui causait des corruptions)
        var socketBuffer = '';

        if (encoding) {
            sock.setEncoding(ENCODING);
            logger('ENCODING: ' + ENCODING);
        }

        // Timeout élevé pour les gros messages (ex: ORU avec PDF en Base64)
        sock.setTimeout(120000);

        sock.on('timeout', function () {
            logger('TIMEOUT: ' + sock.remoteAddress + ':' + sock.remotePort + ' - buffer size: ' + socketBuffer.length);
            sock.destroy();
        });

        function ackn(data, ack_type) {
            //get message ID
            var msg_id = data[0][10];

            var header = [data[0]];

            //switch around sender/receiver names
            header[0][3] = data[0][5];
            header[0][4] = data[0][6];
            header[0][5] = data[0][3];
            header[0][6] = data[0][4];

            var result = hl7.serializeJSON(header);
            result = result + "\r" + "MSA|" + ack_type + "|" + msg_id;

            return result;
        }

        sock.on('data', function (data) {

            socketBuffer += data.toString(ENCODING);

            // dans quel chunk il arrive
            var vtIndex = socketBuffer.indexOf(VT);
            if (vtIndex > -1) {
                socketBuffer = socketBuffer.slice(vtIndex + 1);
            }

            logger('DATA:\nfrom ' + sock.remoteAddress + ' buffer size: ' + socketBuffer.length);

            // dans le chunk courant uniquement — sur les gros messages (128Mo+)
            // FS et CR peuvent arriver dans deux chunks TCP distincts
            var endIndex = socketBuffer.indexOf(FS + CR);
            if (endIndex === -1) {
                // Trame incomplète, on attend le prochain chunk
                return;
            }

            // Trame complète reçue
            var message = socketBuffer.slice(0, endIndex);
            // Reset du buffer pour un éventuel message suivant sur la même connexion
            socketBuffer = socketBuffer.slice(endIndex + 2);

            var data2 = hl7.parseString(message);

            logger('Message complet reçu, taille: ' + message.length);

            /**
             * MLLP HL7 Event. Fired when a HL7 Message is received.
             * @event MLLPServer#hl7
             * @type {object}
             * @property {string} message string containing the HL7 Message
             * @property {function} callback function to send ACK back
             */
            self.emit('hl7', {
                message: message,
                callback: function (ack_type) {
                    var ack = ackn(data2, ack_type);
                    sock.write(VT + ack + FS + CR, ENCODING);
                    logger('ACK: ' + ack_type + ' envoyé à ' + sock.remoteAddress);
                }
            });
        });

        sock.on('error', function (error) {
            logger('ERROR: ' + sock.remoteAddress + ' ' + sock.remotePort + ' - ' + error.message);
        });

        sock.on('close', function () {
            logger('CLOSED: ' + sock.remoteAddress + ' ' + sock.remotePort);
            // Libération mémoire
            socketBuffer = '';
        });

    });

    self.send = function (receivingHost, receivingPort, hl7Data, callback) {
        var sendingClient = new net.connect({
            host: receivingHost,
            port: receivingPort
        }, function () {
            logger('Sending data to ' + receivingHost + ':' + receivingPort);
            sendingClient.write(VT + hl7Data + FS + CR, ENCODING);
        });

        var _terminate = function () {
            logger('closing connection with ' + receivingHost + ':' + receivingPort);
            sendingClient.end();
        };

        sendingClient.on('data', function (rawAckData) {
            logger(receivingHost + ':' + receivingPort + ' ACKED data');

            var ackData = rawAckData
                .toString()
                .replace(VT, '')
                .replace(FS, '');

            callback(null, ackData);
            _terminate();
        });

        sendingClient.on('error', function (error) {
            logger(receivingHost + ':' + receivingPort + ' couldn\'t process data');

            callback(error, null);
            _terminate();
        });
    };

    Server.listen(PORT, HOST);
}

util.inherits(MLLPServer, EventEmitter);

exports.MLLPServer = MLLPServer;