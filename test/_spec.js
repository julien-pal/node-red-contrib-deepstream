var helper = require("node-red-node-test-helper");
var assert = require("assert");
var node = require("../deepstream");

describe("test", () => {
    
    beforeEach(function(done) {
        helper.startServer(done);
    });
    
    afterEach(function () {
        helper.unload().then(() => {
            helper.stopServer(done);
        });
    });
    
    it('should say that server configuration is missing', (done) => {
        var flow = [{id: "n1", type: "Deepstream Record update", name: ""}];
        helper.load(node, flow, () => {
            var n1 = helper.getNode("n1");
            try {
                assert.equal(n1., 'z');
                done();
            }
            catch (e) {
                done(e);
            }
        })
    })
});